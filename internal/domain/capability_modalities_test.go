package domain

import "testing"

func TestClassifyModalities(t *testing.T) {
	vision := []string{
		"gpt-4o", "gpt-4o-mini", "gpt-4.1", "gpt-5", "o1", "o3-mini", "o4-mini",
		"claude-3-5-sonnet-20241022", "claude-sonnet-4-5", "claude-opus-4-1",
		"gemini-2.5-flash", "gemini-1.5-pro", "anthropic/claude-3-haiku",
		"qwen2.5-vl-72b-instruct", "glm-4v-plus", "doubao-seed-1-6",
		"llava-1.5", "internvl2", "step-1o-vision", "some-model-vision-preview",
	}
	for _, model := range vision {
		modalities, known := ClassifyModalities(model)
		if !known {
			t.Fatalf("%s: known=false, want vision family", model)
		}
		if !contains(modalities, "image") {
			t.Fatalf("%s: modalities=%v, want image", model, modalities)
		}
	}

	textOnly := []string{
		"gpt-3.5-turbo", "o1-mini", "o1-preview", "deepseek-chat", "deepseek-r1",
		"claude-2.1", "llama-3.1-70b-instruct", "qwen2.5-72b-instruct", "qwen-max",
		"glm-4-plus", "moonshot-v1-32k", "kimi-k2-0905-preview", "grok-3", "phi-4",
	}
	for _, model := range textOnly {
		modalities, known := ClassifyModalities(model)
		if !known {
			t.Fatalf("%s: known=false, want text-only family", model)
		}
		if contains(modalities, "image") {
			t.Fatalf("%s: modalities=%v, want text only", model, modalities)
		}
	}

	// Unknown families keep "no opinion" so nothing gets gated on a guess.
	for _, model := range []string{"my-company-model", "model", "foo-7b", ""} {
		if modalities, known := ClassifyModalities(model); known {
			t.Fatalf("%s: known=true modalities=%v, want no opinion", model, modalities)
		}
	}

	if modalities, known := ClassifyModalities("qwen2.5-omni-7b"); !known || !contains(modalities, "audio") {
		t.Fatalf("omni should carry audio: %v ok=%v", modalities, known)
	}
}

func TestClassifyModelCarriesModalities(t *testing.T) {
	capability := ClassifyModel("gpt-4o")
	if !contains(capability.InputModalities, "image") {
		t.Fatalf("ClassifyModel(gpt-4o) input=%v, want image", capability.InputModalities)
	}
	capability = ClassifyModel("deepseek-chat")
	if contains(capability.InputModalities, "image") {
		t.Fatalf("ClassifyModel(deepseek-chat) input=%v, want text only", capability.InputModalities)
	}
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
