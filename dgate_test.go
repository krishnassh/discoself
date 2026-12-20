package discoself

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/krishnassh/discoself/types"
)

func handleErr(err error) {
	if err != nil {
		panic(err)
	}
}

// readToken skips live tests unless a token file is present.
func readToken(t *testing.T) []byte {
	token, err := os.ReadFile("test_token")
	if os.IsNotExist(err) {
		t.Skip("no test_token file")
	}
	handleErr(err)
	return token
}

func Test_Close(t *testing.T) {
	token := readToken(t)

	client := NewClient(string(token), &types.DefaultConfig)
	client.AddHandler(types.GatewayEventReady, func(e *types.ReadyEventData) {
		fmt.Printf("%#v", e)
	})

	handleErr(client.Connect())

	time.Sleep(10 * time.Second)
	client.Close()
}
func Test_Main(t *testing.T) {
	token := readToken(t)

	client := NewClient(string(token), &types.DefaultConfig)

	client.AddHandler(types.GatewayEventReady, func(e *types.ReadyEventData) {
		fmt.Printf("%#v\n", e)
	})
	client.AddHandler(types.GatewayEventMessageCreate, func(e *types.MessageEventData) {
		fmt.Printf("%#v\n", e)
	})
	client.AddHandler(types.GatewayEventMessageUpdate, func(e *types.MessageEventData) {
		fmt.Printf("%#v\n", e)
	})

	handleErr(client.Connect())
	<-client.Gateway.CloseChan
}
