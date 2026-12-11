package main

import "github.com/lsafjasf/20261212/internal/tmib"

func buildAccuracyCases() []generatedCase {
	return []generatedCase{
		cleanStripWidth4(),
		cleanStripWidth2(),
		cleanStripWidth1(),
		cleanListWidth4(),
		corruptStripWidth4(),
		corruptListWidth2(),
		corruptStripWidth1(),
	}
}

func cleanStripWidth4() generatedCase {
	m := tmib.DefaultRestart(4)
	elements := make([]uint32, 0, 64)
	for s := 0; s < 4; s++ {
		base := uint32(s * 8)
		for j := uint32(0); j < 12; j++ {
			elements = append(elements, base+(j%8))
		}
		if s < 3 {
			elements = append(elements, m)
		}
	}
	opts := tmib.EncodeOptions{
		Topology: tmib.TopologyStrip, RestartEnabled: true,
		IndexWidth: 4, Flags: tmib.FlagJoint,
		VertexCount: 32, Restart: m,
	}
	return generatedCase{name: "clean_strip_w4", buf: tmib.Encode(opts, elements)}
}

func cleanStripWidth2() generatedCase {
	m := tmib.DefaultRestart(2)
	elements := make([]uint32, 0, 64)
	for s := 0; s < 4; s++ {
		base := uint32(s * 8)
		for j := uint32(0); j < 12; j++ {
			elements = append(elements, base+(j%8))
		}
		if s < 3 {
			elements = append(elements, m)
		}
	}
	opts := tmib.EncodeOptions{
		Topology: tmib.TopologyStrip, RestartEnabled: true,
		IndexWidth: 2, Flags: tmib.FlagJoint,
		VertexCount: 64, Restart: m,
	}
	return generatedCase{name: "clean_strip_w2", buf: tmib.Encode(opts, elements)}
}

func cleanStripWidth1() generatedCase {
	m := tmib.DefaultRestart(1)
	elements := make([]uint32, 0, 64)
	for s := 0; s < 4; s++ {
		base := uint32(s * 8)
		for j := uint32(0); j < 12; j++ {
			elements = append(elements, base+(j%8))
		}
		if s < 3 {
			elements = append(elements, m)
		}
	}
	opts := tmib.EncodeOptions{
		Topology: tmib.TopologyStrip, RestartEnabled: true,
		IndexWidth: 1, Flags: tmib.FlagJoint,
		VertexCount: 200, Restart: m,
	}
	return generatedCase{name: "clean_strip_w1", buf: tmib.Encode(opts, elements)}
}

func cleanListWidth4() generatedCase {
	elements := make([]uint32, 0, 69)
	for i := uint32(0); i < 69; i++ {
		elements = append(elements, i%32)
	}
	opts := tmib.EncodeOptions{
		Topology:    tmib.TopologyList,
		IndexWidth:  4,
		Flags:       tmib.FlagJoint,
		VertexCount: 32,
	}
	return generatedCase{name: "clean_list_w4", buf: tmib.Encode(opts, elements)}
}

// 5 boundary violations interleaved with restart markers.
func corruptStripWidth4() generatedCase {
	m := tmib.DefaultRestart(4)
	elements := []uint32{
		90, 1, 2, 3, m, // bad at 0
		4, 91, 6, m, // bad at 6
		7, 8, 92, 10, 11, m, // bad at 11
		93, 94, 12, // bad at 16, 17
	}
	opts := tmib.EncodeOptions{
		Topology: tmib.TopologyStrip, RestartEnabled: true,
		IndexWidth: 4, Flags: tmib.FlagJoint,
		VertexCount: 16, Restart: m,
	}
	return generatedCase{
		name: "corrupt_strip_w4",
		buf:  tmib.Encode(opts, elements),
	}
}

// 11 boundary violations across list triangles, width 2.
func corruptListWidth2() generatedCase {
	elements := []uint32{
		0, 1, 300, // bad 2
		3, 301, 5, // bad 4
		302, 7, 8, // bad 6
		9, 10, 303, // bad 11
		304, 305, 11, // bad 12, 13
		12, 13, 14,
		306, 307, 308, // bad 18, 19, 20
		15, 309, 310, // bad 22, 23
	}
	opts := tmib.EncodeOptions{
		Topology:    tmib.TopologyList,
		IndexWidth:  2,
		Flags:       tmib.FlagJoint,
		VertexCount: 256,
	}
	return generatedCase{
		name: "corrupt_list_w2",
		buf:  tmib.Encode(opts, elements),
	}
}

// 14 boundary violations across restarted strips, width 1.
func corruptStripWidth1() generatedCase {
	m := tmib.DefaultRestart(1)
	elements := []uint32{
		0, 205, 2, m, // bad 1
		3, 4, 205, 6, m, // bad 6
		205, 8, 9, 10, m, // bad 8
		11, 205, 205, 12, 13, m, // bad 13, 14
		14, 205, 205, 205, 205, // bad 16,17,18,19
		15, 16, 206, 206, 206, 206, 206, 206, 206, // bad 23..28
	}
	opts := tmib.EncodeOptions{
		Topology: tmib.TopologyStrip, RestartEnabled: true,
		IndexWidth: 1, Flags: tmib.FlagJoint,
		VertexCount: 200, Restart: m,
	}
	return generatedCase{
		name: "corrupt_strip_w1",
		buf:  tmib.Encode(opts, elements),
	}
}
