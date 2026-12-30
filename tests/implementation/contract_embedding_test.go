package implementation

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/z46-dev/arctic"
	"github.com/z46-dev/arctic/tests/implementation/embedded_contract"
	"github.com/z46-dev/arctic/tests/util"
)

func TestEmbeddedContractMethods(t *testing.T) {
	var (
		generated []byte
		err       error
	)

	if generated, err = os.ReadFile("embedded_contract/contract_gen.go"); err != nil {
		t.Fatalf("read generated embedded contract: %v", err)
	}

	if strings.Count(string(generated), "// Heartbeat periodically confirms that the client can still reach the command server.") != 2 {
		t.Fatal("expected Heartbeat documentation on both generated methods")
	}

	var (
		server     *arctic.ContractServer[embedded_contract.CommandServer]
		client     *arctic.ContractClient[embedded_contract.CommandServer]
		listenDone chan error
		address    string
	)

	if server, err = arctic.NewContractServer(arctic.ServerConfig{
		BindAddress: "127.0.0.1:0",
		BufferSize:  1024,
		Timeout:     time.Second,
	}, embedded_contract.CommandServerFor()); err != nil {
		t.Fatalf("new contract server: %v", err)
	}

	server.OnClient(func(client *arctic.ContractServerClient[embedded_contract.CommandServer]) {
		client.Contract.OnHeartbeat(func(_ *arctic.ContractContext, request embedded_contract.HeartbeatRequest) (response embedded_contract.HeartbeatResponse) {
			response.SentAt = request.SentAt
			response.ReceivedAt = time.Unix(123, 0)
			return
		})
	})

	listenDone = util.StartServer(t, server.Server)
	address = util.WaitForAddress(t, server.Server)

	t.Cleanup(func() {
		util.CloseServer(t, server.Server, listenDone)
	})

	if client, err = arctic.NewContractClient(arctic.ClientConfig{
		ServerAddress: address,
		BufferSize:    1024,
		Timeout:       time.Second,
	}, embedded_contract.CommandServerFor()); err != nil {
		t.Fatalf("new contract client: %v", err)
	}

	t.Cleanup(func() {
		_ = client.Close()
	})

	if err = client.Connect(); err != nil {
		t.Fatalf("connect contract client: %v", err)
	}

	var (
		sentAt   time.Time = time.Unix(456, 0)
		response embedded_contract.HeartbeatResponse
	)

	if response, err = client.Contract.Heartbeat(context.Background(), embedded_contract.HeartbeatRequest{SentAt: sentAt}); err != nil {
		t.Fatalf("embedded heartbeat call: %v", err)
	}

	if response.SentAt != sentAt || !response.ReceivedAt.Equal(time.Unix(123, 0)) {
		t.Fatalf("unexpected embedded heartbeat response: %+v", response)
	}
}
