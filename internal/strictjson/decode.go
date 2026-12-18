// Package strictjson decodes configuration and model arguments, where an
// omitted option is allowed but an explicit null must not reset a default.
package strictjson

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
)

var rejectNull = json.UnmarshalFromFunc(func(d *jsontext.Decoder, _ any) error {
	if d.PeekKind() == 'n' {
		return errors.New("unexpected null")
	}
	return errors.ErrUnsupported
})

func Unmarshal(data []byte, dst any) error {
	return json.Unmarshal(data, dst, json.RejectUnknownMembers(true), json.WithUnmarshalers(rejectNull))
}
