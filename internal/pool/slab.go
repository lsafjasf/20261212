package pool

import "syscall"

var classSizes = [...]int{
	16,
	32,
	64,
	128,
	256,
	512,
	1024,
	2048,
	4096,
	8192,
	16384,
	32768,
	65536,
	131072,
	262144,
	524288,
	1048576,
	2097152,
	4194304,
	8388608,
}

type slab struct {
	id       uint32
	class    int
	stride   int
	mapSize  int64
	mem      []byte
	freeHead int
	free     int
	live     int
	spare    bool
	inList   bool
	prev     *slab
	next     *slab
}

func classFor(size int) int {
	for i, candidate := range classSizes {
		if size <= candidate {
			return i
		}
	}
	return len(classSizes) - 1
}

func alignUp(value, alignment int) int {
	return (value + alignment - 1) &^ (alignment - 1)
}

func strideFor(class int) int {
	return alignUp(HeaderSize+classSizes[class], 64)
}

func slabSizeFor(class int, stride int) (int, int) {
	desired := 256 << 10
	switch {
	case classSizes[class] <= 4096:
		desired = 256 << 10
	case classSizes[class] <= 65536:
		desired = 512 << 10
	case classSizes[class] <= 524288:
		desired = 2 << 20
	default:
		desired = 4 << 20
	}
	if desired < stride {
		desired = stride
	}
	slots := desired / stride
	if slots < 1 {
		slots = 1
	}
	mapSize := alignUp(slots*stride, pageSize)
	return mapSize, mapSize / stride
}

func mapSlabMemory(size int) ([]byte, error) {
	return syscall.Mmap(
		-1,
		0,
		size,
		syscall.PROT_READ|syscall.PROT_WRITE,
		syscall.MAP_PRIVATE|syscall.MAP_ANON,
	)
}
