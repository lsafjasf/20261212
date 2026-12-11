package bench

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"

	"tierguard/internal/catalog"
)

type Dataset struct {
	Hot  []string
	Cold []string
}

func GenerateDataset(dir string, hotFiles int, hotBytes int64, coldFiles int, coldBytes int64, blockSize int) (Dataset, error) {
	if hotFiles < 0 || coldFiles < 0 || hotBytes < 0 || coldBytes < 0 {
		return Dataset{}, fmt.Errorf("negative dataset size")
	}
	dataset := Dataset{
		Hot:  make([]string, 0, hotFiles),
		Cold: make([]string, 0, coldFiles),
	}
	for index := 0; index < hotFiles; index++ {
		path := filepath.Join(dir, fmt.Sprintf("hot-%04d.dat", index))
		if err := createFile(path, hotBytes, uint64(index)+1, blockSize); err != nil {
			return Dataset{}, err
		}
		dataset.Hot = append(dataset.Hot, path)
	}
	for index := 0; index < coldFiles; index++ {
		path := filepath.Join(dir, fmt.Sprintf("cold-%04d.dat", index))
		if err := createFile(path, coldBytes, uint64(index)+100_000, blockSize); err != nil {
			return Dataset{}, err
		}
		dataset.Cold = append(dataset.Cold, path)
	}
	return dataset, nil
}

func createFile(path string, size int64, seed uint64, blockSize int) error {
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create %s: %w", path, err)
	}
	buffer := make([]byte, min(size, 1<<20))
	state := seed | 1
	for index := 0; index+8 <= len(buffer); index += 8 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		binary.LittleEndian.PutUint64(buffer[index:index+8], state)
	}
	written := int64(0)
	for written < size {
		count := min(int64(len(buffer)), size-written)
		if _, err := file.Write(buffer[:count]); err != nil {
			file.Close()
			return fmt.Errorf("write %s: %w", path, err)
		}
		written += count
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close %s: %w", path, err)
	}
	if _, err := catalog.Create(path, blockSize); err != nil {
		return fmt.Errorf("index %s: %w", path, err)
	}
	return nil
}
