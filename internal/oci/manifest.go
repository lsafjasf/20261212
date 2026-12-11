package oci

import (
	"encoding/json"
	"errors"
	"fmt"
)

const ManifestMediaType = "application/vnd.oci.image.manifest.v1+json"

var (
	ErrInvalidManifest = errors.New("invalid manifest")
	ErrDuplicateLayer  = errors.New("duplicate layer digest")
)

type Layer struct {
	MediaType string `json:"mediaType"`
	Digest    Digest `json:"digest"`
	Size      int64  `json:"size"`
}

type Manifest struct {
	SchemaVersion int     `json:"schemaVersion"`
	MediaType     string  `json:"mediaType"`
	Generation    uint64  `json:"generation"`
	Repository    string  `json:"repository"`
	Layers        []Layer `json:"layers"`
}

func (m Manifest) Validate() error {
	if m.SchemaVersion != 2 {
		return fmt.Errorf("%w: schemaVersion must be 2", ErrInvalidManifest)
	}
	if m.MediaType != ManifestMediaType {
		return fmt.Errorf("%w: unsupported mediaType %q", ErrInvalidManifest, m.MediaType)
	}
	if m.Generation == 0 {
		return fmt.Errorf("%w: generation must be positive", ErrInvalidManifest)
	}
	if m.Repository == "" {
		return fmt.Errorf("%w: repository is required", ErrInvalidManifest)
	}
	if len(m.Layers) == 0 {
		return fmt.Errorf("%w: at least one layer is required", ErrInvalidManifest)
	}
	seen := make(map[Digest]struct{}, len(m.Layers))
	for i, layer := range m.Layers {
		if err := layer.Digest.Validate(); err != nil {
			return fmt.Errorf("%w: layer %d: %v", ErrInvalidManifest, i, err)
		}
		if layer.Size < 0 {
			return fmt.Errorf("%w: layer %d has negative size", ErrInvalidManifest, i)
		}
		if _, exists := seen[layer.Digest]; exists {
			return fmt.Errorf("%w: %s", ErrDuplicateLayer, layer.Digest)
		}
		seen[layer.Digest] = struct{}{}
	}
	return nil
}

func (m Manifest) CanonicalBytes() ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(m)
}

func (m Manifest) Digest() (Digest, error) {
	data, err := m.CanonicalBytes()
	if err != nil {
		return "", err
	}
	return DigestBytes(data), nil
}

func (m Manifest) UniqueLayers() []Layer {
	seen := make(map[Digest]struct{}, len(m.Layers))
	unique := make([]Layer, 0, len(m.Layers))
	for _, layer := range m.Layers {
		if _, exists := seen[layer.Digest]; exists {
			continue
		}
		seen[layer.Digest] = struct{}{}
		unique = append(unique, layer)
	}
	return unique
}

func (m Manifest) ActiveBytes() int64 {
	var total int64
	for _, layer := range m.UniqueLayers() {
		total += layer.Size
	}
	return total
}
