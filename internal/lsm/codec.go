package lsm

import "hash/crc32"

var crcTable = crc32.MakeTable(crc32.Castagnoli)

const (
	walMagic     = "PBWL"
	walHeaderLen = 21 // magic[4] + kind[1] + keyLen[4] + valLen[4] + seq[8]
	crcLen       = 4

	sstMagic     = "PBSST001"
	sstMagicLen  = 8
	sstTailMagic = "PBSSTEND"
	sstFooterLen = 24 // indexOffset[8] + indexBytes[4] + indexCRC[4] + tailMagic[8]
)

func walRecordCRC(kind Kind, key, value []byte, seq uint64, header []byte) uint32 {
	// header is the 17 bytes after the 4-byte magic (kind..seq).
	crc := crc32.Update(0, crcTable, header)
	crc = crc32.Update(crc, crcTable, key)
	crc = crc32.Update(crc, crcTable, value)
	return crc
}
