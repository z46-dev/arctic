package embedded_contract

import "time"

//go:generate go tool github.com/z46-dev/arctic/cmd/arcticgen

type (
	HeartbeatRequest struct {
		SentAt time.Time
	}

	HeartbeatResponse struct {
		SentAt, ReceivedAt time.Time
	}

	__CommonSet__ interface {
		// Heartbeat periodically confirms that the client can still reach the command server.
		Heartbeat(HeartbeatRequest) HeartbeatResponse
	}

	__CommonSetLevelTwo__ interface {
		__CommonSet__
	}

	__CommonSetLevelThree__ interface {
		__CommonSetLevelTwo__
	}

	CommandServerContractDefinition interface {
		__ArcticContract__() struct {
			GeneratedType uint8  `arctic:"name=IntermediateContract"`
			FinalType     string `arctic:"name=CommandServer"`
		}

		__CommonSetLevelThree__
	}
)
