package providers

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"

	"github.com/tokenlive/tokenlive-gateway/pkg/core"
)

const dialectPromptOverride = "prompt_override"

type dialectProtocol int

const (
	dialectProtocolOpenAIChat dialectProtocol = iota
	dialectProtocolOpenAIResponses
	dialectProtocolAnthropic
	dialectProtocolGemini
	dialectProtocolGeminiInteractions
)

type promptOverrideConfig struct {
	Mode                 string   `json:"mode"`
	SystemPrompt         string   `json:"system_prompt,omitempty"`
	StripTags            []string `json:"strip_tags,omitempty"`
	PreserveCacheControl *bool    `json:"preserve_cache_control,omitempty"`
}

func (c *promptOverrideConfig) shouldPreserveCacheControl() bool {
	if c == nil || c.PreserveCacheControl == nil {
		return true
	}
	return *c.PreserveCacheControl
}

var (
	validXMLTagRe   = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_:-]*$`)
	blankLineRe     = regexp.MustCompile(`\r?\n[ \t]*\r?\n`)
	extraNewlinesRe = regexp.MustCompile(`\r?\n(?:[ \t]*\r?\n){2,}`)
)

func parsePromptOverrideConfig(ep *core.Endpoint) (*promptOverrideConfig, bool) {
	if ep == nil || len(ep.DialectImplementations) == 0 || len(ep.DialectConfigs) == 0 {
		return nil, false
	}
	enabled := false
	for _, impl := range ep.DialectImplementations {
		if impl == dialectPromptOverride {
			enabled = true
			break
		}
	}
	if !enabled {
		return nil, false
	}
	raw, ok := ep.DialectConfigs[dialectPromptOverride]
	if !ok {
		return nil, false
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || trimmed[0] != '{' {
		return nil, false
	}
	var cfg promptOverrideConfig
	if err := json.Unmarshal(trimmed, &cfg); err != nil {
		return nil, false
	}
	cfg.Mode = strings.TrimSpace(cfg.Mode)
	if cfg.Mode == "" {
		cfg.Mode = "append"
	}
	switch cfg.Mode {
	case "append", "prepend", "replace", "strip":
	default:
		return nil, false
	}
	if len(cfg.StripTags) > 0 {
		seen := make(map[string]struct{}, len(cfg.StripTags))
		cleaned := make([]string, 0, len(cfg.StripTags))
		for _, tag := range cfg.StripTags {
			tag = strings.TrimSpace(tag)
			if tag == "" || !validXMLTagRe.MatchString(tag) {
				continue
			}
			if _, exists := seen[tag]; exists {
				continue
			}
			seen[tag] = struct{}{}
			cleaned = append(cleaned, tag)
		}
		cfg.StripTags = cleaned
	}
	return &cfg, true
}

// applyPromptOverride applies the configured prompt_override dialect to a request body.
// It is defensive: on invalid JSON or unexpected field shapes, it returns the original body
// unchanged and never mutates the input slice.
func applyPromptOverride(ep *core.Endpoint, proto dialectProtocol, body []byte) ([]byte, bool) {
	cfg, ok := parsePromptOverrideConfig(ep)
	if !ok {
		return body, false
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(body, &payload); err != nil || payload == nil {
		return body, false
	}

	changed := false
	if len(cfg.StripTags) > 0 {
		if stripTagsForProtocol(payload, proto, cfg.StripTags) {
			changed = true
		}
	}
	if applySystemPromptForProtocol(payload, proto, cfg) {
		changed = true
	}
	if !changed {
		return body, false
	}
	out, err := json.Marshal(payload)
	if err != nil {
		return body, false
	}
	return out, true
}

func stripTagsForProtocol(payload map[string]json.RawMessage, proto dialectProtocol, tags []string) bool {
	switch proto {
	case dialectProtocolOpenAIChat:
		return stripOpenAIChatMessages(payload, tags)
	case dialectProtocolOpenAIResponses:
		return stripResponsesInput(payload, tags)
	case dialectProtocolAnthropic:
		return stripAnthropicMessages(payload, tags)
	case dialectProtocolGemini:
		return stripGeminiContents(payload, tags)
	case dialectProtocolGeminiInteractions:
		return stripGeminiInteractionsInput(payload, tags)
	default:
		return false
	}
}

func applySystemPromptForProtocol(payload map[string]json.RawMessage, proto dialectProtocol, cfg *promptOverrideConfig) bool {
	switch proto {
	case dialectProtocolOpenAIChat:
		return applyOpenAIChatPrompt(payload, cfg.SystemPrompt, cfg.Mode)
	case dialectProtocolOpenAIResponses:
		return applyOpenAIResponsesPrompt(payload, cfg.SystemPrompt, cfg.Mode)
	case dialectProtocolAnthropic:
		return applyAnthropicPrompt(payload, cfg.SystemPrompt, cfg.Mode, cfg.shouldPreserveCacheControl())
	case dialectProtocolGemini:
		return applyGeminiPrompt(payload, cfg.SystemPrompt, cfg.Mode, false)
	case dialectProtocolGeminiInteractions:
		return applyGeminiPrompt(payload, cfg.SystemPrompt, cfg.Mode, true)
	default:
		return false
	}
}

// ==========================================
// XML tag stripping (user messages only, with empty-message rollback)
// ==========================================

func stripXMLTags(text string, tags []string) string {
	out := text
	for _, tag := range tags {
		q := regexp.QuoteMeta(tag)
		// 1. Self-closing <tag .../>
		selfClosingRe := regexp.MustCompile(`(?i)<` + q + `(?:\s+[^>]*)?/>`)
		out = selfClosingRe.ReplaceAllString(out, "")
		// 2. Paired <tag ...>...</tag>
		pairedRe := regexp.MustCompile(`(?is)<` + q + `(?:\s+[^>]*)?>.*?</` + q + `\s*>`)
		out = pairedRe.ReplaceAllString(out, "")
		// 3. Unclosed <tag ...> truncated at the next blank line (RE2-safe, no lookahead)
		openRe := regexp.MustCompile(`(?i)<` + q + `(?:\s+[^>]*)?>`)
		out = stripUnclosedXMLTag(out, openRe)
	}
	out = extraNewlinesRe.ReplaceAllString(out, "\n\n")
	return strings.TrimSpace(out)
}

func stripUnclosedXMLTag(s string, openRe *regexp.Regexp) string {
	var b strings.Builder
	remaining := s
	for {
		loc := openRe.FindStringIndex(remaining)
		if loc == nil {
			b.WriteString(remaining)
			break
		}
		b.WriteString(remaining[:loc[0]])
		after := remaining[loc[1]:]
		blankLoc := blankLineRe.FindStringIndex(after)
		if blankLoc == nil {
			break
		}
		remaining = after[blankLoc[1]:]
	}
	return b.String()
}

func stripJSONStringContent(raw json.RawMessage, tags []string) (json.RawMessage, bool) {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return raw, false
	}
	cleaned := stripXMLTags(s, tags)
	if cleaned == s || cleaned == "" {
		return raw, false
	}
	encoded, err := json.Marshal(cleaned)
	if err != nil {
		return raw, false
	}
	return encoded, true
}

func stripTextPartsArray(raw json.RawMessage, tags []string, textTypes map[string]bool, requireTypeMatch bool) (json.RawMessage, bool) {
	var parts []json.RawMessage
	if err := json.Unmarshal(raw, &parts); err != nil || len(parts) == 0 {
		return raw, false
	}
	changed := false
	hasNonText := false
	hasRemainingText := false

	updated := make([]json.RawMessage, len(parts))
	copy(updated, parts)

	for i, rawPart := range parts {
		var part map[string]json.RawMessage
		if err := json.Unmarshal(rawPart, &part); err != nil || part == nil {
			hasNonText = true
			continue
		}
		var partType string
		_ = json.Unmarshal(part["type"], &partType)
		isText := false
		if textTypes != nil {
			if partType == "" {
				_, hasText := part["text"]
				isText = !requireTypeMatch && hasText && len(part) == 1
			} else {
				isText = textTypes[partType]
			}
		} else {
			_, hasText := part["text"]
			isText = hasText && len(part) == 1
		}
		if !isText {
			hasNonText = true
			continue
		}
		var text string
		if err := json.Unmarshal(part["text"], &text); err != nil {
			hasNonText = true
			continue
		}
		cleaned := stripXMLTags(text, tags)
		if cleaned != "" {
			hasRemainingText = true
		}
		if cleaned == text {
			continue
		}
		encodedText, err := json.Marshal(cleaned)
		if err != nil {
			continue
		}
		part["text"] = encodedText
		encodedPart, err := json.Marshal(part)
		if err != nil {
			continue
		}
		updated[i] = encodedPart
		changed = true
	}

	if !changed {
		return raw, false
	}
	// Roll back if stripping would leave an empty user message with no non-text parts.
	if !hasNonText && !hasRemainingText {
		return raw, false
	}
	encoded, err := json.Marshal(updated)
	if err != nil {
		return raw, false
	}
	return encoded, true
}

func stripOpenAIChatMessages(payload map[string]json.RawMessage, tags []string) bool {
	return stripRoleMessages(payload, "messages", tags, map[string]bool{"text": true}, false)
}

func stripAnthropicMessages(payload map[string]json.RawMessage, tags []string) bool {
	return stripRoleMessages(payload, "messages", tags, map[string]bool{"text": true}, true)
}

func stripRoleMessages(payload map[string]json.RawMessage, key string, tags []string, textTypes map[string]bool, requireTypeMatch bool) bool {
	rawMessages, ok := payload[key]
	if !ok {
		return false
	}
	var messages []json.RawMessage
	if err := json.Unmarshal(rawMessages, &messages); err != nil || len(messages) == 0 {
		return false
	}
	changed := false
	for i, rawMsg := range messages {
		var msg map[string]json.RawMessage
		if err := json.Unmarshal(rawMsg, &msg); err != nil || msg == nil {
			continue
		}
		var role string
		_ = json.Unmarshal(msg["role"], &role)
		if role != "user" {
			continue
		}
		content, hasContent := msg["content"]
		if !hasContent {
			continue
		}
		trimmed := bytes.TrimSpace(content)
		if len(trimmed) == 0 {
			continue
		}
		var newContent json.RawMessage
		var msgChanged bool
		if trimmed[0] == '"' {
			newContent, msgChanged = stripJSONStringContent(content, tags)
		} else if trimmed[0] == '[' {
			newContent, msgChanged = stripTextPartsArray(content, tags, textTypes, requireTypeMatch)
		}
		if !msgChanged {
			continue
		}
		msg["content"] = newContent
		encoded, err := json.Marshal(msg)
		if err != nil {
			continue
		}
		messages[i] = encoded
		changed = true
	}
	if !changed {
		return false
	}
	encoded, err := json.Marshal(messages)
	if err != nil {
		return false
	}
	payload[key] = encoded
	return true
}

func stripResponsesInput(payload map[string]json.RawMessage, tags []string) bool {
	rawInput, ok := payload["input"]
	if !ok {
		return false
	}
	trimmed := bytes.TrimSpace(rawInput)
	if len(trimmed) == 0 {
		return false
	}
	if trimmed[0] == '"' {
		newInput, changed := stripJSONStringContent(rawInput, tags)
		if changed {
			payload["input"] = newInput
		}
		return changed
	}
	if trimmed[0] != '[' {
		return false
	}
	var items []json.RawMessage
	if err := json.Unmarshal(rawInput, &items); err != nil || len(items) == 0 {
		return false
	}
	textTypes := map[string]bool{"input_text": true, "text": true}
	changed := false
	for i, rawItem := range items {
		var item map[string]json.RawMessage
		if err := json.Unmarshal(rawItem, &item); err != nil || item == nil {
			continue
		}
		var role, itemType string
		_ = json.Unmarshal(item["role"], &role)
		_ = json.Unmarshal(item["type"], &itemType)
		if role == "user" {
			content, hasContent := item["content"]
			if !hasContent {
				continue
			}
			cTrim := bytes.TrimSpace(content)
			if len(cTrim) == 0 {
				continue
			}
			var newContent json.RawMessage
			var itemChanged bool
			if cTrim[0] == '"' {
				newContent, itemChanged = stripJSONStringContent(content, tags)
			} else if cTrim[0] == '[' {
				newContent, itemChanged = stripTextPartsArray(content, tags, textTypes, false)
			}
			if itemChanged {
				item["content"] = newContent
				if encoded, err := json.Marshal(item); err == nil {
					items[i] = encoded
					changed = true
				}
			}
		} else if role == "" && textTypes[itemType] {
			newText, itemChanged := stripJSONStringContent(item["text"], tags)
			if itemChanged {
				item["text"] = newText
				if encoded, err := json.Marshal(item); err == nil {
					items[i] = encoded
					changed = true
				}
			}
		}
	}
	if !changed {
		return false
	}
	encoded, err := json.Marshal(items)
	if err != nil {
		return false
	}
	payload["input"] = encoded
	return true
}

func stripGeminiContents(payload map[string]json.RawMessage, tags []string) bool {
	rawContents, ok := payload["contents"]
	if !ok {
		return false
	}
	var contents []json.RawMessage
	if err := json.Unmarshal(rawContents, &contents); err != nil || len(contents) == 0 {
		return false
	}
	changed := false
	for i, rawItem := range contents {
		var item map[string]json.RawMessage
		if err := json.Unmarshal(rawItem, &item); err != nil || item == nil {
			continue
		}
		var role string
		_ = json.Unmarshal(item["role"], &role)
		if role != "" && role != "user" {
			continue
		}
		rawParts, hasParts := item["parts"]
		if !hasParts {
			continue
		}
		newParts, itemChanged := stripTextPartsArray(rawParts, tags, nil, false)
		if !itemChanged {
			continue
		}
		item["parts"] = newParts
		if encoded, err := json.Marshal(item); err == nil {
			contents[i] = encoded
			changed = true
		}
	}
	if !changed {
		return false
	}
	encoded, err := json.Marshal(contents)
	if err != nil {
		return false
	}
	payload["contents"] = encoded
	return true
}

func stripGeminiInteractionsInput(payload map[string]json.RawMessage, tags []string) bool {
	rawInput, ok := payload["input"]
	if !ok {
		return false
	}
	trimmed := bytes.TrimSpace(rawInput)
	if len(trimmed) == 0 {
		return false
	}
	if trimmed[0] == '"' {
		newInput, changed := stripJSONStringContent(rawInput, tags)
		if changed {
			payload["input"] = newInput
		}
		return changed
	}
	if trimmed[0] != '[' {
		return false
	}
	var items []json.RawMessage
	if err := json.Unmarshal(rawInput, &items); err != nil || len(items) == 0 {
		return false
	}
	changed := false
	for i, rawItem := range items {
		var item map[string]json.RawMessage
		if err := json.Unmarshal(rawItem, &item); err != nil || item == nil {
			continue
		}
		var role, itemType string
		_ = json.Unmarshal(item["role"], &role)
		_ = json.Unmarshal(item["type"], &itemType)
		if role == "user" {
			content, hasContent := item["content"]
			if !hasContent {
				continue
			}
			cTrim := bytes.TrimSpace(content)
			if len(cTrim) == 0 {
				continue
			}
			var newContent json.RawMessage
			var itemChanged bool
			if cTrim[0] == '"' {
				newContent, itemChanged = stripJSONStringContent(content, tags)
			} else if cTrim[0] == '[' {
				newContent, itemChanged = stripTextPartsArray(content, tags, map[string]bool{"text": true}, false)
			}
			if itemChanged {
				item["content"] = newContent
				if encoded, err := json.Marshal(item); err == nil {
					items[i] = encoded
					changed = true
				}
			}
		} else if role == "" && itemType == "text" {
			if newText, itemChanged := stripJSONStringContent(item["text"], tags); itemChanged {
				item["text"] = newText
				if encoded, err := json.Marshal(item); err == nil {
					items[i] = encoded
					changed = true
				}
			}
		}
	}
	if !changed {
		return false
	}
	encoded, err := json.Marshal(items)
	if err != nil {
		return false
	}
	payload["input"] = encoded
	return true
}

// ==========================================
// System prompt rewriting (4 protocols)
// ==========================================

func joinPrompt(existing, prompt, mode string) string {
	if existing == "" {
		return prompt
	}
	if mode == "prepend" {
		return prompt + "\n" + existing
	}
	return existing + "\n" + prompt
}

func makeTextMessage(role, content string) json.RawMessage {
	raw, _ := json.Marshal(map[string]string{"role": role, "content": content})
	return raw
}

func makeTextBlock(text string) json.RawMessage {
	raw, _ := json.Marshal(map[string]string{"type": "text", "text": text})
	return raw
}

func isSystemRole(rawMsg json.RawMessage) bool {
	var header struct {
		Role string `json:"role"`
	}
	if err := json.Unmarshal(rawMsg, &header); err != nil {
		return false
	}
	return header.Role == "system" || header.Role == "developer"
}

func applyOpenAIChatPrompt(payload map[string]json.RawMessage, prompt, mode string) bool {
	rawMessages, ok := payload["messages"]
	var messages []json.RawMessage
	if ok {
		if err := json.Unmarshal(rawMessages, &messages); err != nil {
			return false
		}
	} else if mode == "strip" {
		return false
	}

	if mode == "strip" {
		filtered := make([]json.RawMessage, 0, len(messages))
		removed := false
		for _, m := range messages {
			if isSystemRole(m) {
				removed = true
				continue
			}
			filtered = append(filtered, m)
		}
		if !removed {
			return false
		}
		encoded, err := json.Marshal(filtered)
		if err != nil {
			return false
		}
		payload["messages"] = encoded
		return true
	}

	if prompt == "" {
		return false
	}

	if mode == "replace" {
		next := make([]json.RawMessage, 0, len(messages)+1)
		next = append(next, makeTextMessage("system", prompt))
		for _, m := range messages {
			if isSystemRole(m) {
				continue
			}
			next = append(next, m)
		}
		encoded, err := json.Marshal(next)
		if err != nil {
			return false
		}
		payload["messages"] = encoded
		return true
	}

	// append / prepend
	targetIdx := -1
	for i, m := range messages {
		if isSystemRole(m) {
			targetIdx = i
			if mode == "prepend" {
				break
			}
		}
	}
	if targetIdx < 0 {
		next := make([]json.RawMessage, 0, len(messages)+1)
		next = append(next, makeTextMessage("system", prompt))
		next = append(next, messages...)
		encoded, err := json.Marshal(next)
		if err != nil {
			return false
		}
		payload["messages"] = encoded
		return true
	}

	var msg map[string]json.RawMessage
	if err := json.Unmarshal(messages[targetIdx], &msg); err != nil || msg == nil {
		return false
	}
	contentTrim := bytes.TrimSpace(msg["content"])
	if len(contentTrim) == 0 || bytes.Equal(contentTrim, []byte("null")) {
		encodedPrompt, err := json.Marshal(prompt)
		if err != nil {
			return false
		}
		msg["content"] = encodedPrompt
	} else if contentTrim[0] == '"' {
		var existing string
		if err := json.Unmarshal(msg["content"], &existing); err != nil {
			return false
		}
		encodedPrompt, err := json.Marshal(joinPrompt(existing, prompt, mode))
		if err != nil {
			return false
		}
		msg["content"] = encodedPrompt
	} else if contentTrim[0] == '[' {
		var parts []json.RawMessage
		if err := json.Unmarshal(msg["content"], &parts); err != nil {
			return false
		}
		block := makeTextBlock(prompt)
		if mode == "prepend" {
			parts = append([]json.RawMessage{block}, parts...)
		} else {
			parts = append(parts, block)
		}
		encodedParts, err := json.Marshal(parts)
		if err != nil {
			return false
		}
		msg["content"] = encodedParts
	} else {
		return false
	}
	encodedMsg, err := json.Marshal(msg)
	if err != nil {
		return false
	}
	messages[targetIdx] = encodedMsg
	encoded, err := json.Marshal(messages)
	if err != nil {
		return false
	}
	payload["messages"] = encoded
	return true
}

func applyOpenAIResponsesPrompt(payload map[string]json.RawMessage, prompt, mode string) bool {
	if mode == "strip" {
		changed := false
		if _, exists := payload["instructions"]; exists {
			delete(payload, "instructions")
			changed = true
		}
		if stripSystemItemsFromArray(payload, "input") {
			changed = true
		}
		return changed
	}

	if prompt == "" {
		return false
	}

	if mode == "replace" {
		encodedPrompt, err := json.Marshal(prompt)
		if err != nil {
			return false
		}
		payload["instructions"] = encodedPrompt
		stripSystemItemsFromArray(payload, "input")
		return true
	}

	// append / prepend
	rawInst, exists := payload["instructions"]
	if !exists || bytes.Equal(bytes.TrimSpace(rawInst), []byte("null")) {
		encodedPrompt, err := json.Marshal(prompt)
		if err != nil {
			return false
		}
		payload["instructions"] = encodedPrompt
		return true
	}
	var existing string
	if err := json.Unmarshal(rawInst, &existing); err != nil {
		return false
	}
	encodedPrompt, err := json.Marshal(joinPrompt(existing, prompt, mode))
	if err != nil {
		return false
	}
	payload["instructions"] = encodedPrompt
	return true
}

func stripSystemItemsFromArray(payload map[string]json.RawMessage, key string) bool {
	raw, ok := payload[key]
	if !ok {
		return false
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return false
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return false
	}
	filtered := make([]json.RawMessage, 0, len(items))
	removed := false
	for _, item := range items {
		if isSystemRole(item) {
			removed = true
			continue
		}
		filtered = append(filtered, item)
	}
	if !removed {
		return false
	}
	encoded, err := json.Marshal(filtered)
	if err != nil {
		return false
	}
	payload[key] = encoded
	return true
}

func applyAnthropicPrompt(payload map[string]json.RawMessage, prompt, mode string, preserveCacheControl bool) bool {
	rawSystem, exists := payload["system"]
	if mode == "strip" {
		if !exists {
			return false
		}
		delete(payload, "system")
		return true
	}
	if prompt == "" {
		return false
	}
	trimmed := bytes.TrimSpace(rawSystem)
	if mode == "replace" || !exists || len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		encodedPrompt, err := json.Marshal(prompt)
		if err != nil {
			return false
		}
		payload["system"] = encodedPrompt
		return true
	}
	if trimmed[0] == '"' {
		var existing string
		if err := json.Unmarshal(rawSystem, &existing); err != nil {
			return false
		}
		encodedPrompt, err := json.Marshal(joinPrompt(existing, prompt, mode))
		if err != nil {
			return false
		}
		payload["system"] = encodedPrompt
		return true
	}
	if trimmed[0] == '[' {
		var blocks []json.RawMessage
		if err := json.Unmarshal(rawSystem, &blocks); err != nil {
			return false
		}
		if len(blocks) == 0 {
			encodedPrompt, err := json.Marshal(prompt)
			if err != nil {
				return false
			}
			payload["system"] = encodedPrompt
			return true
		}
		if !preserveCacheControl {
			targetIdx := -1
			for i, rawBlock := range blocks {
				var blk map[string]json.RawMessage
				if err := json.Unmarshal(rawBlock, &blk); err != nil || blk == nil {
					continue
				}
				var bType string
				_ = json.Unmarshal(blk["type"], &bType)
				if bType == "text" {
					targetIdx = i
					if mode == "prepend" {
						break
					}
				}
			}
			if targetIdx >= 0 {
				var blk map[string]json.RawMessage
				if err := json.Unmarshal(blocks[targetIdx], &blk); err == nil {
					var existing string
					if err := json.Unmarshal(blk["text"], &existing); err == nil {
						if encodedText, err := json.Marshal(joinPrompt(existing, prompt, mode)); err == nil {
							blk["text"] = encodedText
							if encodedBlk, err := json.Marshal(blk); err == nil {
								blocks[targetIdx] = encodedBlk
								if encoded, err := json.Marshal(blocks); err == nil {
									payload["system"] = encoded
									return true
								}
							}
						}
					}
				}
			}
		}
		// Default (preserveCacheControl=true) or fallback when no text block exists:
		// add a separate block so existing cache_control markers remain intact.
		block := makeTextBlock(prompt)
		if mode == "prepend" {
			blocks = append([]json.RawMessage{block}, blocks...)
		} else {
			blocks = append(blocks, block)
		}
		encoded, err := json.Marshal(blocks)
		if err != nil {
			return false
		}
		payload["system"] = encoded
		return true
	}
	return false
}

func applyGeminiPrompt(payload map[string]json.RawMessage, prompt, mode string, defaultSnake bool) bool {
	camel, hasCamel := payload["systemInstruction"]
	snake, hasSnake := payload["system_instruction"]
	if mode == "strip" {
		changed := false
		if hasCamel {
			delete(payload, "systemInstruction")
			changed = true
		}
		if hasSnake {
			delete(payload, "system_instruction")
			changed = true
		}
		return changed
	}
	if prompt == "" {
		return false
	}

	useSnake := defaultSnake
	if hasCamel && !hasSnake {
		useSnake = false
	} else if !hasCamel && hasSnake {
		useSnake = true
	}
	key := "systemInstruction"
	raw := camel
	if useSnake {
		key = "system_instruction"
		raw = snake
	}

	setBothIfNeeded := func(val json.RawMessage) {
		payload[key] = val
		if hasCamel && hasSnake {
			payload["systemInstruction"] = val
			payload["system_instruction"] = val
		}
	}

	trimmed := bytes.TrimSpace(raw)
	if mode == "replace" || len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		encoded, err := json.Marshal(map[string]interface{}{
			"parts": []map[string]string{{"text": prompt}},
		})
		if err != nil {
			return false
		}
		setBothIfNeeded(encoded)
		return true
	}

	if trimmed[0] == '"' {
		var existing string
		if err := json.Unmarshal(raw, &existing); err != nil {
			return false
		}
		encoded, err := json.Marshal(joinPrompt(existing, prompt, mode))
		if err != nil {
			return false
		}
		setBothIfNeeded(encoded)
		return true
	}

	if trimmed[0] == '{' {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
			return false
		}
		var parts []json.RawMessage
		if rawParts, ok := obj["parts"]; ok {
			if err := json.Unmarshal(rawParts, &parts); err != nil {
				return false
			}
		}
		part, _ := json.Marshal(map[string]string{"text": prompt})
		if len(parts) == 0 {
			parts = []json.RawMessage{part}
		} else if mode == "prepend" {
			parts = append([]json.RawMessage{part}, parts...)
		} else {
			parts = append(parts, part)
		}
		encodedParts, err := json.Marshal(parts)
		if err != nil {
			return false
		}
		obj["parts"] = encodedParts
		encodedObj, err := json.Marshal(obj)
		if err != nil {
			return false
		}
		setBothIfNeeded(encodedObj)
		return true
	}
	return false
}
