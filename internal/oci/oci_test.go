package oci

import (
	"errors"
	"testing"
)

func TestDigestParsing(t *testing.T) {
	good := DigestBytes([]byte("hello"))
	parsed, err := ParseDigest(good.String())
	if err != nil || parsed != good {
		t.Fatalf("ParseDigest(%q) = %q, %v", good, parsed, err)
	}
	for _, value := range []string{
		"",
		"sha256:abc",
		"md5:00000000000000000000000000000000",
		"sha256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
		"sha256:zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
	} {
		if _, err := ParseDigest(value); !errors.Is(err, ErrInvalidDigest) {
			t.Errorf("ParseDigest(%q) error = %v", value, err)
		}
	}
}

func TestManifestValidationAndDigest(t *testing.T) {
	layer := Layer{
		MediaType: "application/vnd.oci.image.layer.v1.tar+gzip",
		Digest:    DigestBytes([]byte("layer")),
		Size:      5,
	}
	manifest := Manifest{
		SchemaVersion: 2,
		MediaType:     ManifestMediaType,
		Generation:    1,
		Repository:    "repo-a",
		Layers:        []Layer{layer},
	}
	if err := manifest.Validate(); err != nil {
		t.Fatal(err)
	}
	first, err := manifest.Digest()
	if err != nil {
		t.Fatal(err)
	}
	manifest.Generation = 2
	second, err := manifest.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("generation change did not change manifest digest")
	}
	manifest.Layers = append(manifest.Layers, layer)
	if err := manifest.Validate(); !errors.Is(err, ErrDuplicateLayer) {
		t.Fatalf("duplicate layer error = %v", err)
	}
}
