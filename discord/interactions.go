package discord

import (
	"fmt"

	"github.com/goccy/go-json"
	"github.com/krishnassh/discoself/types"
	"github.com/valyala/fasthttp"
)

// GetSlashCommands fetches the slash command index for a guild.
func GetSlashCommands(gateway *Gateway, guildID string) (types.ApplicationCommandIndex, error) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("GET")
	setCommonHeaders(req, gateway, fmt.Sprintf("https://discord.com/channels/%s", guildID))
	req.SetRequestURI("https://discord.com/api/v9/guilds/" + guildID + "/application-command-index")

	if err := requestClient.Do(req, resp); err != nil {
		return types.ApplicationCommandIndex{}, err
	}
	if !isSuccess(resp) {
		return types.ApplicationCommandIndex{}, parseError(resp)
	}

	var index types.ApplicationCommandIndex
	if err := json.Unmarshal(resp.Body(), &index); err != nil {
		return types.ApplicationCommandIndex{}, err
	}
	return index, nil
}

// GetUserSlashCommands fetches the slash command index for the current user.
func GetUserSlashCommands(gateway *Gateway) (types.ApplicationCommandIndex, error) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("GET")
	setCommonHeaders(req, gateway, "https://discord.com/channels/@me")
	req.SetRequestURI("https://discord.com/api/v9/users/@me/application-command-index")

	if err := requestClient.Do(req, resp); err != nil {
		return types.ApplicationCommandIndex{}, err
	}
	if !isSuccess(resp) {
		return types.ApplicationCommandIndex{}, parseError(resp)
	}

	var index types.ApplicationCommandIndex
	if err := json.Unmarshal(resp.Body(), &index); err != nil {
		return types.ApplicationCommandIndex{}, err
	}
	return index, nil
}

// SendSlashCommand sends a slash command interaction to a channel.
func SendSlashCommand(gateway *Gateway, channelID string, guildID string, command types.ApplicationCommand) bool {
	// A made-up ID must not be stored: the gateway would try to resume it.
	sessionID := gateway.sessionID()
	if sessionID == "" {
		sessionID = GenerateSessionID()
	}

	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("POST")
	req.Header.SetContentType("application/json")
	setCommonHeaders(req, gateway, fmt.Sprintf("https://discord.com/channels/%s/%s", guildID, channelID))
	req.SetRequestURI("https://discord.com/api/v9/interactions")
	data := map[string]any{
		"version": command.Version, "id": command.ID, "name": command.Name, "type": 1,
		"options": []any{}, "attachments": []any{},
		"application_command": map[string]any{
			"id": command.ID, "type": 1, "application_id": command.ApplicationID,
			"version": command.Version, "name": command.Name, "description": command.Description,
			"dm_permission": true, "options": []any{}, "integration_types": []int{0},
		},
	}
	if err := setJSONBody(req, commandInteraction(command.ApplicationID, guildID, channelID, sessionID, data)); err != nil {
		fmt.Println("Error:", err)
		return false
	}

	if err := requestClient.Do(req, resp); err != nil {
		fmt.Println("Error:", err)
		return false
	}
	return isSuccess(resp)
}

// SendSlashCommandWithOptions sends a slash command interaction with options to a channel.
func SendSlashCommandWithOptions(gateway *Gateway, channelID string, guildID string, command types.ApplicationCommand, options []any) bool {
	// A made-up ID must not be stored: the gateway would try to resume it.
	sessionID := gateway.sessionID()
	if sessionID == "" {
		sessionID = GenerateSessionID()
	}

	if options == nil {
		options = []any{}
	}

	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("POST")
	req.Header.SetContentType("application/json")
	setCommonHeaders(req, gateway, fmt.Sprintf("https://discord.com/channels/%s/%s", guildID, channelID))
	req.SetRequestURI("https://discord.com/api/v9/interactions")
	data := map[string]any{
		"version": command.Version, "id": command.ID, "name": command.Name, "type": 1,
		"options": options, "attachments": []any{},
	}
	if err := setJSONBody(req, commandInteraction(command.ApplicationID, guildID, channelID, sessionID, data)); err != nil {
		fmt.Println("Error:", err)
		return false
	}

	if err := requestClient.Do(req, resp); err != nil {
		fmt.Println("Error:", err)
		return false
	}
	return isSuccess(resp)
}

// ClickButton clicks a message component button. interactionID is the custom_id of the button.
func ClickButton(gateway *Gateway, e *types.MessageEventData, interactionID string) bool {
	// A made-up ID must not be stored: the gateway would try to resume it.
	sessionID := gateway.sessionID()
	if sessionID == "" {
		sessionID = GenerateSessionID()
	}

	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("POST")
	req.Header.SetContentType("application/json")
	setCommonHeaders(req, gateway, fmt.Sprintf("https://discord.com/channels/%s/%s", e.GuildID, e.ChannelID))
	req.SetRequestURI("https://discord.com/api/v9/interactions")
	applicationID := e.ApplicationID
	if applicationID == "" {
		applicationID = e.Author.ID
	}
	body := map[string]any{
		"type": 3, "nonce": GenerateNonce(), "channel_id": e.ChannelID,
		"message_flags": e.Flags, "message_id": e.ID, "application_id": applicationID,
		"session_id": sessionID,
		"data":       map[string]any{"component_type": 2, "custom_id": interactionID},
	}
	if e.GuildID != "" { // absent in DMs
		body["guild_id"] = e.GuildID
	}
	if err := setJSONBody(req, body); err != nil {
		fmt.Println("Error:", err)
		return false
	}

	if err := requestClient.Do(req, resp); err != nil {
		fmt.Println("Error:", err)
		return false
	}
	return isSuccess(resp)
}
func commandInteraction(applicationID, guildID, channelID, sessionID string, data map[string]any) map[string]any {
	body := map[string]any{
		"type": 2, "application_id": applicationID, "channel_id": channelID,
		"session_id": sessionID, "nonce": GenerateNonce(), "data": data,
		"analytics_location": "slash_ui",
	}
	if guildID != "" { // absent in DMs
		body["guild_id"] = guildID
	}
	return body
}
