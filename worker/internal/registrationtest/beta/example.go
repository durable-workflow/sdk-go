package beta

import "context"

func Run(_ context.Context, in struct{ Value string }) (string, error) {
	return "beta:" + in.Value, nil
}
