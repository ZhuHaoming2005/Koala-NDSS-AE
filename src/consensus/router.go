package consensus

import "log"

func HandleQCByteMsg(inputMsg []byte) {
	switch consensus {
	case PBFT:
		HandlePBFTByteMsg(inputMsg)
	case HotStuff:
		HandleHotStuffByteMsg(inputMsg)
	default:
		log.Printf("consensus type %v not supported in HandleQCByteMsg", consensus)
	}
}
