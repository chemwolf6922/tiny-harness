//go:build linux

package feishu

import (
	"bytes"
	"cmp"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"regexp"
	"strings"

	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/larksuite/oapi-sdk-go/v3/channel/normalize"
)

type attachment struct {
	kind, key, name string
}

type content struct {
	text    string
	files   []attachment
	omitted bool
}

type element struct {
	Tag       string `json:"tag"`
	Text      string `json:"text"`
	Href      string `json:"href"`
	UserID    string `json:"user_id"`
	UserName  string `json:"user_name"`
	ImageKey  string `json:"image_key"`
	FileKey   string `json:"file_key"`
	FileName  string `json:"file_name"`
	EmojiType string `json:"emoji_type"`
}

type post struct {
	Title   string      `json:"title"`
	Content [][]element `json:"content"`
}

var errContent = errors.New("feishu: invalid message content")

func decodePost(data []byte) (post, error) {
	var fields map[string]jsontext.Value
	if json.Unmarshal(data, &fields) != nil || len(fields) == 0 {
		return post{}, errContent
	}
	if fields["content"] == nil {
		if fields["zh_cn"] != nil {
			data = fields["zh_cn"]
		} else if fields["en_us"] != nil {
			data = fields["en_us"]
		} else {
			// Use the first locale in wire order, not map iteration order.
			// The nonempty object above has already been validated.
			dec := jsontext.NewDecoder(bytes.NewReader(data))
			dec.ReadToken()
			first, _ := dec.ReadToken()
			data = fields[first.String()]
		}
	}
	var p post
	if json.Unmarshal(data, &p) != nil || p.Content == nil {
		return post{}, errContent
	}
	return p, nil
}

var mentionKey = regexp.MustCompile(`@_user_[0-9]+`)

func (r *Receiver) parse(kind, raw string, mentions []store.Mention) (content, error) {
	data := []byte(raw)
	names := make(map[string]string)
	for _, m := range mentions {
		name := ""
		if m.OpenID != r.botOpenID {
			if m.Name == "" {
				continue
			}
			name = "@" + strings.TrimPrefix(m.Name, "@")
		}
		// Posts can reference either the placeholder or the open ID.
		if m.Key != "" {
			names[m.Key] = name
		}
		if m.OpenID != "" {
			names[m.OpenID] = name
		}
	}
	resolve := func(key string) string {
		if name, ok := names[key]; ok {
			return name
		}
		return key
	}

	var p post
	switch kind {
	case "text":
		var body struct {
			Text *string `json:"text"`
		}
		if json.Unmarshal(data, &body) != nil || body.Text == nil {
			return content{}, errContent
		}
		text := mentionKey.ReplaceAllStringFunc(*body.Text, resolve)
		return content{text: strings.TrimSpace(text)}, nil
	case "post":
		var err error
		p, err = decodePost(data)
		if err != nil {
			return content{}, err
		}
	case "file", "media":
		_, resources := normalize.ParseContent(kind, raw)
		if len(resources) == 0 {
			return content{}, errContent
		}
		file := resources[0]
		return content{files: []attachment{{kind: kind, key: file.FileKey, name: file.FileName}}}, nil
	case "image", "audio":
		// The SDK normalizer discards file_name on these two message types.
		var e element
		if json.Unmarshal(data, &e) != nil {
			return content{}, errContent
		}
		file := attachment{kind: kind, key: e.FileKey, name: e.FileName}
		if kind == "image" {
			file.key = e.ImageKey
		}
		return content{files: []attachment{file}}, nil
	default:
		// Other message types can use the same field names for unrelated
		// structures (e.g. a task's summary is itself a post).
		var fields map[string]jsontext.Value
		if json.Unmarshal(data, &fields) != nil {
			return content{}, errContent
		}
		for _, key := range []string{"text", "summary", "title"} {
			if fields[key].Kind() != '"' {
				continue
			}
			if json.Unmarshal(fields[key], &p.Title) != nil {
				return content{}, errContent
			}
			if strings.TrimSpace(p.Title) != "" {
				break
			}
		}
		if kind == "interactive" && fields["elements"] != nil && json.Unmarshal(fields["elements"], &p.Content) != nil {
			r.logger.Warn("feishu: unrecognized card elements; using summary only")
			p.Content = nil
		}
	}

	return r.renderPost(p, names, kind == "post"), nil
}

func (r *Receiver) renderPost(p post, names map[string]string, isPost bool) content {
	var result content
	var text strings.Builder
	text.WriteString(p.Title)
	for _, row := range p.Content {
		if text.Len() > 0 {
			text.WriteByte('\n')
		}
		for _, e := range row {
			switch e.Tag {
			case "a":
				if e.Text == "" {
					text.WriteString(e.Href)
				} else {
					text.WriteString("[" + e.Text + "](" + e.Href + ")")
				}
			case "at":
				if name, ok := names[e.UserID]; ok {
					text.WriteString(name)
				} else if e.UserID != r.botOpenID {
					text.WriteString("@" + strings.TrimPrefix(cmp.Or(e.UserName, e.UserID), "@"))
				}
			case "img", "media":
				// The resource endpoint cannot download card attachments.
				if !isPost {
					result.omitted = true
					continue
				}
				if e.Tag == "media" {
					result.files = append(result.files, attachment{kind: "media", key: e.FileKey, name: e.FileName})
				}
				if e.Tag == "img" || e.ImageKey != "" {
					result.files = append(result.files, attachment{kind: "image", key: e.ImageKey})
				}
			case "emotion":
				text.WriteString(":" + e.EmojiType + ":")
			case "hr":
				text.WriteString("---")
			default:
				text.WriteString(e.Text)
			}
		}
	}
	result.text = strings.TrimSpace(text.String())
	if !isPost && result.text == "" {
		result.text = "[Unsupported Feishu message type]"
	}
	return result
}
