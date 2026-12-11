package migrate_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"layerhandover/internal/catalog"
	"layerhandover/internal/migrate"
	"layerhandover/internal/oci"
	"layerhandover/internal/repo"
)

type fixture struct {
	manifest oci.Manifest
	store    *repo.MemoryStore
	contents [][]byte
}

func makeFixture(t *testing.T, id string, sequence uint64, count, size int) fixture {
	t.Helper()
	store := repo.NewMemoryStore(id)
	result := fixture{store: store}
	result.manifest = oci.Manifest{
		SchemaVersion: 2,
		MediaType:     oci.ManifestMediaType,
		Generation:    sequence,
		Repository:    id,
	}
	for index := range count {
		data := bytes.Repeat([]byte{byte('a' + index%26)}, size)
		data = append(data, []byte(fmt.Sprintf(":%s:%d", id, index))...)
		digest := oci.DigestBytes(data)
		if err := store.Install(context.Background(), digest, int64(len(data)), bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		result.manifest.Layers = append(result.manifest.Layers, oci.Layer{
			MediaType: "application/vnd.oci.image.layer.v1.tar+gzip",
			Digest:    digest,
			Size:      int64(len(data)),
		})
		result.contents = append(result.contents, data)
	}
	return result
}

func TestRunMigratesAndActivatesCompleteGeneration(t *testing.T) {
	source := makeFixture(t, "source", 1, 6, 2048)
	generation, err := catalog.NewGeneration(1, source.store, source.manifest)
	if err != nil {
		t.Fatal(err)
	}
	active, err := catalog.New(generation)
	if err != nil {
		t.Fatal(err)
	}
	target := repo.NewMemoryStore("target")

	report, err := migrate.Run(context.Background(), active, migrate.Options{
		SourceManifest: source.manifest,
		Source:         source.store,
		Target:         target,
		TargetSequence: 2,
		Workers:        4,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !report.Checks.ManifestComplete || !report.Checks.DigestsVerified {
		t.Fatalf("invalid report checks: %+v", report.Checks)
	}
	if report.TargetManifest == "" || active.ActiveGeneration() != 2 {
		t.Fatalf("target was not activated: generation=%d report=%+v", active.ActiveGeneration(), report)
	}
	if target.Count() != len(source.manifest.Layers) {
		t.Fatalf("target has %d layers, want %d", target.Count(), len(source.manifest.Layers))
	}

	var output bytes.Buffer
	pull, err := active.Pull(context.Background(), &output)
	if err != nil {
		t.Fatal(err)
	}
	if pull.Generation != 2 || pull.Repository != "target" {
		t.Fatalf("pull used wrong generation: %+v", pull)
	}
	if !bytes.Equal(output.Bytes(), bytes.Join(source.contents, nil)) {
		t.Fatal("post-cutover pull returned wrong layer bytes")
	}
}

func TestCorruptSourceAbortsBeforeCutover(t *testing.T) {
	source := makeFixture(t, "source", 1, 3, 1024)
	generation, err := catalog.NewGeneration(1, source.store, source.manifest)
	if err != nil {
		t.Fatal(err)
	}
	active, err := catalog.New(generation)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := source.manifest.Layers[1]
	source.store.Replace(corrupt.Digest, bytes.Repeat([]byte{'z'}, int(corrupt.Size)))

	_, err = migrate.Run(context.Background(), active, migrate.Options{
		SourceManifest: source.manifest,
		Source:         source.store,
		Target:         repo.NewMemoryStore("target"),
		TargetSequence: 2,
		Workers:        3,
	})
	if !errors.Is(err, repo.ErrDigestMismatch) {
		t.Fatalf("Run error = %v, want ErrDigestMismatch", err)
	}
	if active.ActiveGeneration() != 1 {
		t.Fatalf("failed migration activated generation %d", active.ActiveGeneration())
	}
}

func TestFilesystemMigrationHonorsTempBudget(t *testing.T) {
	sourceStore, err := repo.NewFSStore("source", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	manifest := oci.Manifest{
		SchemaVersion: 2,
		MediaType:     oci.ManifestMediaType,
		Generation:    1,
		Repository:    "source",
	}
	for index := range 20 {
		data := bytes.Repeat([]byte{byte(index)}, 4096)
		digest := oci.DigestBytes(data)
		if err := sourceStore.Install(context.Background(), digest, int64(len(data)), bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		manifest.Layers = append(manifest.Layers, oci.Layer{
			MediaType: "application/vnd.oci.image.layer.v1.tar+gzip",
			Digest:    digest,
			Size:      int64(len(data)),
		})
	}
	activeBytes := manifest.ActiveBytes()
	limiter := repo.NewSpaceLimiter(activeBytes * 12 / 100)
	targetStore, err := repo.NewFSStore("target", t.TempDir(), limiter)
	if err != nil {
		t.Fatal(err)
	}
	generation, err := catalog.NewGeneration(1, sourceStore, manifest)
	if err != nil {
		t.Fatal(err)
	}
	active, err := catalog.New(generation)
	if err != nil {
		t.Fatal(err)
	}
	report, err := migrate.Run(context.Background(), active, migrate.Options{
		SourceManifest: manifest,
		Source:         sourceStore,
		Target:         targetStore,
		TargetSequence: 2,
		Workers:        16,
		TempLimiter:    limiter,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !report.Checks.TempWithinBudget {
		t.Fatalf("temp budget exceeded: peak=%d limit=%d", report.TempPeakBytes, report.TempLimitBytes)
	}
	if report.TempPeakBytes > activeBytes*12/100 {
		t.Fatalf("peak temp bytes %d exceed 12%% of %d", report.TempPeakBytes, activeBytes)
	}
}

func TestTooLargeLayerCannotFitTempBudget(t *testing.T) {
	sourceStore, err := repo.NewFSStore("source", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{'x'}, 4096)
	digest := oci.DigestBytes(data)
	if err := sourceStore.Install(context.Background(), digest, int64(len(data)), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	manifest := oci.Manifest{
		SchemaVersion: 2,
		MediaType:     oci.ManifestMediaType,
		Generation:    1,
		Repository:    "source",
		Layers: []oci.Layer{{
			MediaType: "application/vnd.oci.image.layer.v1.tar+gzip",
			Digest:    digest,
			Size:      int64(len(data)),
		}},
	}
	limiter := repo.NewSpaceLimiter(100)
	targetStore, err := repo.NewFSStore("target", t.TempDir(), limiter)
	if err != nil {
		t.Fatal(err)
	}
	generation, err := catalog.NewGeneration(1, sourceStore, manifest)
	if err != nil {
		t.Fatal(err)
	}
	active, err := catalog.New(generation)
	if err != nil {
		t.Fatal(err)
	}
	_, err = migrate.Run(context.Background(), active, migrate.Options{
		SourceManifest: manifest,
		Source:         sourceStore,
		Target:         targetStore,
		TargetSequence: 2,
		Workers:        1,
		TempLimiter:    limiter,
	})
	if !errors.Is(err, repo.ErrTempBudgetExceeded) {
		t.Fatalf("Run error = %v, want ErrTempBudgetExceeded", err)
	}
	if active.ActiveGeneration() != 1 {
		t.Fatal("failed migration changed active generation")
	}
}
