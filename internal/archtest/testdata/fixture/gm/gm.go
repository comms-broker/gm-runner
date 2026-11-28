package gm

import (
	"context"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

func Allowed(ctx context.Context, cli *libgm.Client) error {
	cli.SetEventHandler(func(any) {})
	defer cli.Disconnect()
	return cli.Connect(ctx)
}

type wrapped struct{ *libgm.Client }

func Embedded(ctx context.Context, w wrapped) error {
	return w.DeleteConversation(ctx, "1", "")
}

func Forbidden(ctx context.Context, cli *libgm.Client) error {
	if err := cli.MarkRead(ctx, "1", "2"); err != nil {
		return err
	}
	if err := cli.SetTyping(ctx, "1", nil); err != nil {
		return err
	}
	update := cli.UpdateSettings
	_ = update
	react := (*libgm.Client).SendReaction
	_, err := react(cli, ctx, &gmproto.SendReactionRequest{})
	return err
}
