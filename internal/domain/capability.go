package domain

import "strings"

// Capability kinds. A model has exactly one primary kind; the endpoints list
// carries anything else the model also serves.
const (
	CapabilityKindChat       = "chat"
	CapabilityKindImageGen   = "image_gen"
	CapabilityKindImageEdit  = "image_edit"
	CapabilityKindVideo      = "video"
	CapabilityKindEmbedding  = "embedding"
	CapabilityKindAudioTTS   = "audio_tts"
	CapabilityKindAudioSTT   = "audio_stt"
	CapabilityKindRerank     = "rerank"
	CapabilityKindModeration = "moderation"
)

// Capability sources. Manual rows are operator overrides and must never be
// overwritten by discovery auto-tagging or by a catalog sync. Catalog rows are
// owned by the sync service, so it may refresh them freely.
const (
	CapabilitySourceBuiltin   = "builtin"
	CapabilitySourceDiscovery = "discovery"
	CapabilitySourceManual    = "manual"
	CapabilitySourceCatalog   = "catalog"
	// CapabilitySourceLearned is written by the proxy when an upstream rejects a
	// multimodal request with a "text-only" error: real evidence beats a name
	// heuristic, so it is treated as curated by the gate, but it is not an
	// operator override and may be refreshed by discovery/catalog later.
	CapabilitySourceLearned = "learned"
)

// CatalogWritable reports whether a catalog sync may replace a row holding the
// given source. The rule is simply "not an operator override": every other
// source (builtin name heuristic, discovery auto-tag, an earlier catalog sync)
// is machine-generated and a real catalog entry is strictly better evidence.
func CatalogWritable(source string) bool {
	return NormalizeCapabilitySource(source) != CapabilitySourceManual
}

// ClassifierOwned reports whether a row's contents came from the built-in name
// classifier rather than from an operator or a curated catalog.
//
// Such a row holds no decision worth preserving, so re-deriving it is safe —
// and necessary, or improving a rule would never reach the models it already
// labelled. The other two sources must not be overwritten by it: a manual row
// is the operator's intent, and a catalog row carries limits, prices and
// curated modalities that the built-in guess does not know.
func ClassifierOwned(source string) bool {
	switch NormalizeCapabilitySource(source) {
	case CapabilitySourceBuiltin, CapabilitySourceDiscovery:
		return true
	default:
		return false
	}
}

// Capability describes *how to talk to* a model: which endpoint, which request
// encoding, how many input images it accepts, whether the call is async.
// It is the protocol counterpart of ModelMetadata (which describes what the
// model is: context window, vendor, price).
type Capability struct {
	Model             string   `json:"model"`
	Kind              string   `json:"kind"`
	Provider          string   `json:"provider"`
	Endpoints         []string `json:"endpoints"`
	InputFormats      []string `json:"input_formats"`
	InputModalities   []string `json:"input_modalities"`
	OutputModalities  []string `json:"output_modalities"`
	MaxInputImages    int      `json:"max_input_images"`
	MaxOutputTokens   int      `json:"max_output_tokens"`
	SupportsStream    bool     `json:"supports_stream"`
	SupportsTools     bool     `json:"supports_tools"`
	SupportsJSONMode  bool     `json:"supports_json_mode"`
	AsyncTask         bool     `json:"async_task"`
	SizeOptions       string   `json:"size_options"`
	Source            string   `json:"source"`
	Notes             string   `json:"notes"`
	UpdatedAt         string   `json:"updated_at"`
	ResolvedByBuiltin bool     `json:"resolved_by_builtin,omitempty"`
}

// capabilityKinds is the canonical kind list.
var capabilityKinds = []string{
	CapabilityKindChat,
	CapabilityKindImageGen,
	CapabilityKindImageEdit,
	CapabilityKindVideo,
	CapabilityKindEmbedding,
	CapabilityKindAudioTTS,
	CapabilityKindAudioSTT,
	CapabilityKindRerank,
	CapabilityKindModeration,
}

// CapabilityKinds returns every supported kind.
func CapabilityKinds() []string {
	out := make([]string, len(capabilityKinds))
	copy(out, capabilityKinds)
	return out
}

// NormalizeCapabilityKind maps an arbitrary kind string onto the canonical set.
// Unknown or empty input falls back to chat — the safe default, because
// treating an exotic model as a chat model only costs a wrong label, while
// treating a chat model as an image model routes traffic to an endpoint the
// model does not serve.
func NormalizeCapabilityKind(kind string) string {
	k := strings.ToLower(strings.TrimSpace(kind))
	switch k {
	case "image", "image_gen", "image_generation", "text2image", "t2i":
		return CapabilityKindImageGen
	case "image_edit", "edit", "image_editing", "i2i", "inpainting":
		return CapabilityKindImageEdit
	case "video", "video_gen", "text2video", "t2v":
		return CapabilityKindVideo
	case "embedding", "embeddings", "text_embedding":
		return CapabilityKindEmbedding
	case "tts", "audio_tts", "speech":
		return CapabilityKindAudioTTS
	case "stt", "audio_stt", "asr", "transcribe", "transcription":
		return CapabilityKindAudioSTT
	case "rerank", "reranker":
		return CapabilityKindRerank
	case "moderation", "moderations":
		return CapabilityKindModeration
	case "", "chat", "llm", "text", "chat_completion", "completion":
		return CapabilityKindChat
	default:
		return CapabilityKindChat
	}
}

// NormalizeCapabilitySource keeps only the known provenance values.
func NormalizeCapabilitySource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case CapabilitySourceDiscovery:
		return CapabilitySourceDiscovery
	case CapabilitySourceManual:
		return CapabilitySourceManual
	case CapabilitySourceCatalog:
		return CapabilitySourceCatalog
	case CapabilitySourceLearned:
		return CapabilitySourceLearned
	default:
		return CapabilitySourceBuiltin
	}
}

// HasEndpoint reports whether the capability lists the given path suffix,
// e.g. "/v1/images/edits".
func (c Capability) HasEndpoint(path string) bool {
	want := strings.TrimSpace(path)
	if want == "" {
		return false
	}
	for _, ep := range c.Endpoints {
		if strings.EqualFold(strings.TrimSpace(ep), want) {
			return true
		}
	}
	return false
}

// HasInputFormat reports whether a request encoding is supported ("json" or
// "multipart").
func (c Capability) HasInputFormat(format string) bool {
	want := strings.ToLower(strings.TrimSpace(format))
	if want == "" {
		return false
	}
	for _, f := range c.InputFormats {
		if strings.EqualFold(strings.TrimSpace(f), want) {
			return true
		}
	}
	return false
}

// CanAcceptImages reports whether the model takes image input at all.
func (c Capability) CanAcceptImages() bool {
	for _, m := range c.InputModalities {
		if strings.EqualFold(strings.TrimSpace(m), "image") {
			return true
		}
	}
	return false
}

// IsImageModel reports whether the primary kind is image generation or edit.
func (c Capability) IsImageModel() bool {
	return c.Kind == CapabilityKindImageGen || c.Kind == CapabilityKindImageEdit
}

// SplitCSV splits a comma separated column value into a clean slice.
func SplitCSV(raw string) []string {
	out := []string{}
	for _, part := range strings.Split(raw, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		out = append(out, p)
	}
	return out
}

// JoinCSV renders a slice back into a comma separated column value.
func JoinCSV(items []string) string {
	out := []string{}
	seen := map[string]bool{}
	for _, item := range items {
		v := strings.TrimSpace(item)
		if v == "" || seen[strings.ToLower(v)] {
			continue
		}
		seen[strings.ToLower(v)] = true
		out = append(out, v)
	}
	return strings.Join(out, ",")
}

// ---------------------------------------------------------------------------
// Built-in classifier
// ---------------------------------------------------------------------------

// providerRules maps a model-name prefix onto a provider slug. Longest prefix
// wins, so check order matters only for ties.
var providerRules = []struct {
	prefix   string
	provider string
}{
	{"gpt-", "openai"},
	{"chatgpt", "openai"},
	{"o1", "openai"},
	{"o3", "openai"},
	{"o4", "openai"},
	{"dall-e", "openai"},
	{"text-embedding", "openai"},
	{"omni-moderation", "openai"},
	{"sora", "openai"},
	{"claude", "anthropic"},
	{"gemini", "google"},
	{"imagen", "google"},
	{"veo", "google"},
	{"grok", "xai"},
	{"deepseek", "deepseek"},
	{"qwen", "alibaba"},
	{"qwq", "alibaba"},
	{"glm", "zhipu"},
	{"kimi", "moonshot"},
	{"moonshot", "moonshot"},
	{"minicpm", "openbmb"},
	{"yi-", "01ai"},
	{"baichuan", "baichuan"},
	{"ernie", "baidu"},
	{"hunyuan", "tencent"},
	// Hunyuan's short alias is "hy<generation>" / "hy-", enumerated rather than
	// written as a bare "hy" on purpose: that would also swallow unrelated
	// names such as hyperclova or hyperbolic/<org>/<model>. Same reasoning as
	// the o1/o3/o4 entries above; a new generation needs a new line.
	{"hy-", "tencent"},
	{"hy3", "tencent"},
	{"hy4", "tencent"},
	{"mimo", "xiaomi"},
	{"step-", "stepfun"},
	{"doubao", "bytedance"},
	{"seed", "bytedance"},
	{"kling", "kuaishou"},
	{"hailuo", "minimax"},
	{"flux", "blackforestlabs"},
	{"stable-diffusion", "stabilityai"},
	{"midjourney", "midjourney"},
	{"command-r", "cohere"},
	{"llama", "meta"},
	// Mistral AI's product lines. Only the flagship starts with "mistral", so
	// every other family is a distinct prefix and needs its own entry. They do
	// not shadow each other: matching is longest-prefix-wins, and no sibling
	// name extends the parent's.
	{"mistral", "mistral"},
	{"codestral", "mistral"},
	{"devstral", "mistral"},
	{"magistral", "mistral"},
	{"ministral", "mistral"},
	{"mixtral", "mistral"},
	{"voxtral", "mistral"},
	// Google's open-weight line. "diffusiongemma" is a separate spelling (it
	// does not begin with "gemma"), so it cannot ride on that entry.
	{"gemma", "google"},
	{"diffusiongemma", "google"},
	// NVIDIA publishes most models as nvidia/<family>. The org prefix is
	// stripped before matching, so each family name is listed explicitly —
	// including the literal "nvidia-" spelling that a few rows double up on.
	{"nvidia", "nvidia"},
	{"nemotron", "nvidia"},
	{"nv-", "nvidia"},
	{"riva-", "nvidia"},
	{"minimax", "minimax"},
	{"longcat", "meituan"},
	// "ling-" rather than a bare "ling", so the prefix cannot leak into names
	// such as labs-leanstral. Same reasoning as the hy/hy- entries above.
	{"ling-", "inclusionai"},
}

// InferProvider guesses the vendor from a model name. Empty when unknown.
func InferProvider(model string) string {
	name := strings.ToLower(strings.TrimSpace(model))
	// Strip an org prefix such as "openai/gpt-4o" or "google/gemini-2.5-flash".
	if idx := strings.LastIndex(name, "/"); idx >= 0 {
		name = name[idx+1:]
	}
	best := ""
	for _, rule := range providerRules {
		if strings.HasPrefix(name, rule.prefix) && len(rule.prefix) > len(best) {
			best = rule.prefix
		}
	}
	if best == "" {
		return ""
	}
	for _, rule := range providerRules {
		if rule.prefix == best {
			return rule.provider
		}
	}
	return ""
}

// ClassifyModel infers a capability from the model name alone. It is the
// fallback used when no registry row exists, and the seed used to auto-tag
// models the first time discovery sees them.
//
// The rules are deliberately conservative: a model we cannot recognise stays a
// plain chat model rather than being handed an endpoint it does not serve.
func ClassifyModel(model string) Capability {
	name := strings.ToLower(strings.TrimSpace(model))
	base := name
	if idx := strings.LastIndex(base, "/"); idx >= 0 {
		base = base[idx+1:]
	}
	cap := Capability{
		Model:            strings.TrimSpace(model),
		Kind:             CapabilityKindChat,
		Provider:         InferProvider(model),
		Endpoints:        []string{"/v1/chat/completions"},
		InputFormats:     []string{"json"},
		InputModalities:  []string{"text"},
		OutputModalities: []string{"text"},
		SupportsStream:   true,
		Source:           CapabilitySourceBuiltin,
	}

	switch {
	case strings.Contains(base, "embedding"):
		cap.Kind = CapabilityKindEmbedding
		cap.Endpoints = []string{"/v1/embeddings"}
		cap.SupportsStream = false
		cap.OutputModalities = []string{"embedding"}
		return cap

	case strings.Contains(base, "rerank"):
		cap.Kind = CapabilityKindRerank
		cap.Endpoints = []string{"/v1/rerank"}
		cap.SupportsStream = false
		cap.OutputModalities = []string{"score"}
		return cap

	case strings.Contains(base, "moderation"):
		cap.Kind = CapabilityKindModeration
		cap.Endpoints = []string{"/v1/moderations"}
		cap.SupportsStream = false
		return cap

	case strings.Contains(base, "whisper"), strings.Contains(base, "-asr"),
		strings.Contains(base, "transcribe"):
		cap.Kind = CapabilityKindAudioSTT
		cap.Endpoints = []string{"/v1/audio/transcriptions"}
		cap.InputFormats = []string{"multipart"}
		cap.InputModalities = []string{"audio"}
		cap.SupportsStream = false
		return cap

	case strings.Contains(base, "tts"), strings.Contains(base, "speech"):
		cap.Kind = CapabilityKindAudioTTS
		cap.Endpoints = []string{"/v1/audio/speech"}
		cap.OutputModalities = []string{"audio"}
		cap.SupportsStream = false
		return cap

	// Video: async submit + poll by nature.
	case strings.Contains(base, "sora"), strings.Contains(base, "veo"),
		strings.Contains(base, "kling"), strings.Contains(base, "hailuo"),
		strings.Contains(base, "runway"), strings.Contains(base, "video"):
		cap.Kind = CapabilityKindVideo
		cap.Endpoints = []string{"/v1/videos"}
		cap.OutputModalities = []string{"video"}
		cap.AsyncTask = true
		cap.SupportsStream = false
		cap.InputModalities = []string{"text", "image"}
		return cap
	}

	// ---- image models -----------------------------------------------------
	isImage := strings.Contains(base, "image") || strings.Contains(base, "dall-e") ||
		strings.Contains(base, "imagen") || strings.Contains(base, "flux") ||
		strings.Contains(base, "stable-diffusion") || strings.Contains(base, "midjourney") ||
		strings.Contains(base, "seedream") || strings.Contains(base, "-sd")
	if !isImage {
		// Chat models: attach the family's input modalities when we know them,
		// so the capabilities page and the routing gate stop treating every
		// model as text-only.
		if modalities, known := ClassifyModalities(model); known {
			cap.InputModalities = modalities
		}
		return cap
	}
	cap.OutputModalities = []string{"image"}

	switch {
	// grok2api's image editor: JSON only, multipart is rejected with 415.
	case strings.Contains(base, "grok") && strings.Contains(base, "edit"):
		cap.Kind = CapabilityKindImageEdit
		cap.Endpoints = []string{"/v1/images/edits"}
		cap.InputFormats = []string{"json"}
		cap.InputModalities = []string{"text", "image"}
		cap.MaxInputImages = 8
		cap.SupportsStream = false
		cap.Notes = "grok2api: /v1/images/edits accepts application/json only (multipart -> 415)"
		return cap

	case strings.Contains(base, "grok"):
		cap.Kind = CapabilityKindImageGen
		cap.Endpoints = []string{"/v1/images/generations"}
		cap.InputModalities = []string{"text"}
		cap.SupportsStream = false
		return cap

	// Gemini's image family stays on the chat protocol: image in, image out.
	case strings.Contains(base, "gemini"), strings.Contains(base, "imagen"):
		cap.Kind = CapabilityKindImageEdit
		cap.Endpoints = []string{"/v1/chat/completions"}
		cap.InputFormats = []string{"json"}
		cap.InputModalities = []string{"text", "image"}
		cap.OutputModalities = []string{"text", "image"}
		cap.MaxInputImages = 8
		cap.Notes = "Gemini image models take/return images over /v1/chat/completions, not /v1/images/*"
		return cap

	// OpenAI's gpt-image family serves both endpoints and both encodings.
	case strings.Contains(base, "gpt-image"):
		cap.Kind = CapabilityKindImageEdit
		cap.Endpoints = []string{"/v1/images/generations", "/v1/images/edits"}
		cap.InputFormats = []string{"json", "multipart"}
		cap.InputModalities = []string{"text", "image"}
		cap.MaxInputImages = 16
		cap.SupportsStream = false
		cap.SizeOptions = "auto,1024x1024,1024x1536,1536x1024"
		return cap

	case strings.Contains(base, "dall-e"):
		cap.Kind = CapabilityKindImageGen
		cap.Endpoints = []string{"/v1/images/generations"}
		cap.InputModalities = []string{"text"}
		cap.SupportsStream = false
		cap.SizeOptions = "1024x1024,1792x1024,1024x1792"
		return cap

	default:
		cap.Kind = CapabilityKindImageGen
		cap.Endpoints = []string{"/v1/images/generations"}
		cap.InputModalities = []string{"text"}
		cap.SupportsStream = false
		return cap
	}
}

// ClassifyModalities returns the input modalities a model accepts when its
// family is recognisable from the name alone, and known=false when we have no
// opinion. keep it conservative in both directions: a wrong "vision" is a
// harmless label, a wrong "text only" would route image requests away from a
// model that could have served them.
//
// It backs both the builtin capability tag (so the Capabilities page does not
// show every vision model as "text only") and the capability gate (so image
// requests skip models that are confidently text-only without an operator
// having to annotate each one by hand).
func ClassifyModalities(model string) (modalities []string, known bool) {
	base := strings.ToLower(strings.TrimSpace(model))
	if idx := strings.LastIndex(base, "/"); idx >= 0 {
		base = base[idx+1:]
	}
	if base == "" {
		return nil, false
	}

	vision := false
	switch {
	case base == "o1" || strings.HasPrefix(base, "o1-"):
		// o1 itself takes images; the mini/preview cut-downs did not.
		vision = !strings.HasPrefix(base, "o1-mini") && !strings.HasPrefix(base, "o1-preview")
	case strings.HasPrefix(base, "o3"), strings.HasPrefix(base, "o4"):
		vision = true
	}
	for _, prefix := range visionModelPrefixes {
		if strings.HasPrefix(base, prefix) {
			vision = true
			break
		}
	}
	if !vision && (strings.Contains(base, "vision") || strings.Contains(base, "-vl") ||
		strings.Contains(base, "vl-") || strings.Contains(base, "-omni") || strings.Contains(base, "omni-") ||
		strings.Contains(base, "multimodal")) {
		vision = true
	}
	if vision {
		modalities = []string{"text", "image"}
		if strings.Contains(base, "omni") || strings.Contains(base, "audio") {
			modalities = append(modalities, "audio")
		}
		return modalities, true
	}

	for _, prefix := range textOnlyModelPrefixes {
		if strings.HasPrefix(base, prefix) {
			return []string{"text"}, true
		}
	}
	return nil, false
}

// visionModelPrefixes are chat model families known to accept image input.
var visionModelPrefixes = []string{
	"gpt-4o", "gpt-4.1", "gpt-4.5", "gpt-4-turbo", "gpt-4-vision", "gpt-5", "chatgpt-4o",
	"claude-3", "claude-4", "claude-sonnet-4", "claude-opus-4", "claude-haiku-4",
	"gemini-1.5", "gemini-2", "gemini-3", "gemini-exp", "gemini-pro-vision",
	"glm-4v", "glm-4.1v", "glm-4.5v", "glm-4.6v",
	"doubao-vision", "doubao-seed", "doubao-1.5-vision", "doubao-1-5-vision",
	"qwen-vl", "qwen2-vl", "qwen2.5-vl", "qwen3-vl", "qwen-omni", "qwen2.5-omni", "qwen3-omni",
	"internvl", "pixtral", "llava", "minicpm-v",
	"step-1o", "step-1v", "yi-vision", "yi-vl", "deepseek-vl", "kimi-vl",
	"ernie-4.5-vl", "grok-4", "grok-2-vision",
}

// textOnlyModelPrefixes are chat families whose APIs do not take images.
// Anything not listed (and not matched as vision above) stays "no opinion".
var textOnlyModelPrefixes = []string{
	"gpt-3.5", "text-davinci", "text-curie", "text-babbage", "text-ada", "davinci", "curie", "babbage", "ada",
	"o1-mini", "o1-preview",
	"deepseek-chat", "deepseek-reasoner", "deepseek-r1", "deepseek-v2", "deepseek-v3", "deepseek-coder",
	"claude-2", "claude-instant", "claude-v2",
	"llama-2", "llama-3-", "llama-3.1", "llama3-", "codellama",
	"mistral-7b", "mixtral", "codestral", "magistral",
	"qwen-turbo", "qwen-plus", "qwen-max", "qwen-long", "qwq", "qwen2.5-", "qwen3-",
	"glm-4-plus", "glm-4-air", "glm-4-flash", "glm-4-long", "glm-4.5", "glm-4.6", "chatglm",
	"moonshot-v1", "kimi-k2",
	"command-r", "command-a",
	"grok-3", "grok-2",
	"yi-large", "yi-medium", "yi-lightning",
	"step-2", "step-1",
	"phi-3", "phi-4",
}
