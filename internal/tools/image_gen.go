//go:build linux

package tools

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"

	"github.com/chemwolf6922/tiny-harness/internal/llm"
	"github.com/chemwolf6922/tiny-harness/internal/store"
	"github.com/openai/openai-go/v4"
	"github.com/openai/openai-go/v4/option"
)

const generateImage = "generate_image"

func imageDefinition() llm.Tool {
	return llm.Tool{
		Name: generateImage, Description: "Generate an image or edit workspace images. Returns a saved path, not a chat message. Use send_file with that path in a later step to deliver it.",
		Parameters: []byte(`{
			"type":"object","additionalProperties":false,"required":["prompt"],
			"properties":{
				"prompt":{"type":"string","description":"Describe the image to create or the edits to make."},
				"output_path":{"type":"string","description":"Workspace path ending in .png, .jpg or .jpeg. Defaults to a new PNG in outbox/."},
				"reference_images":{"type":"array","items":{"type":"string"},"description":"Ordered PNG or JPEG workspace paths to edit. Omit to generate from text."},
				"size":{"type":"string","description":"WIDTHxHEIGHT or auto. Defaults to 1024x1024."},
				"quality":{"type":"string","enum":["auto","low","medium","high","xhigh","max"],"description":"Defaults to high."},
				"background":{"type":"string","enum":["auto","opaque","transparent"]}
			}
		}`),
	}
}

type imageArguments struct {
	Prompt          string   `json:"prompt"`
	OutputPath      string   `json:"output_path"`
	ReferenceImages []string `json:"reference_images"`
	Size            string   `json:"size"`
	Quality         string   `json:"quality"`
	Background      string   `json:"background"`
}

func (r *Registry) generateImage(ctx context.Context, chatID string, args imageArguments) result {
	if args.OutputPath == "" {
		args.OutputPath = "outbox/image-" + rand.Text() + ".png"
	}
	var format string
	switch strings.ToLower(path.Ext(args.OutputPath)) {
	case ".png":
		format = "png"
	case ".jpg", ".jpeg":
		format = "jpeg"
	default:
		return failure("image output path must end in .png, .jpg or .jpeg")
	}

	var files []io.Reader
	for i, ref := range args.ReferenceImages {
		if ref == "" {
			return invalidArguments()
		}
		data, err := r.download(ctx, chatID, ref)
		if err != nil {
			return toolFailure(err, "cannot download reference image")
		}
		mime := http.DetectContentType(data)
		if mime != "image/png" && mime != "image/jpeg" {
			return failure("reference images must be PNG or JPEG")
		}
		name := fmt.Sprintf("image-%d.%s", i+1, strings.TrimPrefix(mime, "image/"))
		files = append(files, openai.File(bytes.NewReader(data), name, mime))
	}

	resp, err := r.requestImage(ctx, args, format, files)
	if resp != nil {
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return failure(fmt.Sprintf("image generation: HTTP %d", resp.StatusCode))
		}
	}
	if err != nil {
		return toolFailure(err, "image generation: request failed")
	}
	// Do not occupy a decode slot while Azure is generating the image.
	release, err := store.AcquireImageSlot(ctx)
	if err != nil {
		return failure(err.Error())
	}
	defer release()
	var body struct {
		Data []struct {
			Image []byte `json:"b64_json"`
		} `json:"data"`
	}
	if err := json.UnmarshalRead(resp.Body, &body); err != nil || len(body.Data) != 1 {
		if ctx.Err() != nil {
			return failure(ctx.Err().Error())
		}
		return failure("image generation: invalid response")
	}
	data := body.Data[0].Image
	if _, _, got, err := store.DecodeImage(data); err != nil || got != format {
		return failure("image generation: invalid or unexpected image format")
	}
	if err := ctx.Err(); err != nil {
		return failure(err.Error())
	}
	if _, err := r.sandbox.Upload(ctx, chatID, args.OutputPath, io.NopCloser(bytes.NewReader(data))); err != nil {
		return toolFailure(err, "cannot save generated image")
	}
	return encode(struct {
		Path  string `json:"path"`
		Bytes int    `json:"bytes"`
	}{args.OutputPath, len(data)}, "")
}

func (r *Registry) requestImage(ctx context.Context, args imageArguments, format string, files []io.Reader) (*http.Response, error) {
	cfg := r.imageGen
	var resp *http.Response
	api := openai.NewImageService(
		option.WithHeader("api-key", string(cfg.APIKey)),
		option.WithHTTPClient(&http.Client{
			Transport:     r.transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}),
		option.WithMaxRetries(0), option.WithMiddleware(skipImageErrorBody), option.WithResponseBodyInto(&resp),
	)
	var err error
	if len(files) == 0 {
		_, err = api.Generate(ctx, openai.ImageGenerateParams{
			Model: openai.ImageModel(cfg.Deployment), Prompt: args.Prompt, N: openai.Int(1),
			Size: openai.ImageGenerateParamsSize(args.Size), Quality: openai.ImageGenerateParamsQuality(args.Quality),
			Background: openai.ImageGenerateParamsBackground(args.Background), OutputFormat: openai.ImageGenerateParamsOutputFormat(format),
		}, option.WithBaseURL(cfg.Endpoint+"/openai/v1/"), option.WithQuery("api-version", "preview"))
	} else {
		base := cfg.Endpoint + "/openai/deployments/" + url.PathEscape(cfg.Deployment) + "/"
		_, err = api.Edit(ctx, openai.ImageEditParams{
			Image: openai.ImageEditParamsImageUnion{OfFileArray: files}, Prompt: args.Prompt, N: openai.Int(1),
			Size: openai.ImageEditParamsSize(args.Size), Quality: openai.ImageEditParamsQuality(args.Quality),
			Background: openai.ImageEditParamsBackground(args.Background), OutputFormat: openai.ImageEditParamsOutputFormat(format),
		}, option.WithBaseURL(base), option.WithQuery("api-version", "2025-04-01-preview"))
	}
	return resp, err
}

// The SDK otherwise reads the entire error body before returning the status.
func skipImageErrorBody(req *http.Request, next option.MiddlewareNext) (*http.Response, error) {
	resp, err := next(req)
	if err == nil && resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		resp.Body = http.NoBody
	}
	return resp, err
}
