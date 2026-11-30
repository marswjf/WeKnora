package chatpipeline

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestMalformedChineseGraphJSON(t *testing.T) {
	_, err := NewFormater().ParseGraph(context.Background(), "```json\n[{\"entity\":\"量化交易\"}模型]\n```")
	var syntax *json.SyntaxError
	if err == nil || !strings.Contains(err.Error(), "invalid character 'æ' after array element") || !errors.As(err, &syntax) || syntax.Offset == 0 {
		t.Fatalf("lost JSON syntax offset or changed failure: %v", err)
	}
}
