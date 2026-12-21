package discord

import (
	"fmt"

	"github.com/goccy/go-json"
	"github.com/krishnassh/discoself/types"
	"github.com/valyala/fasthttp"
)

// GetUser fetches a user's profile by ID.
func GetUser(gateway *Gateway, userID string) (types.User, error) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("GET")
	setCommonHeaders(req, gateway, "https://discord.com/channels/@me")
	req.SetRequestURI("https://discord.com/api/v9/users/" + userID)

	if err := requestClient.Do(req, resp); err != nil {
		return types.User{}, err
	}
	if !isSuccess(resp) {
		return types.User{}, parseError(resp)
	}

	var user types.User
	if err := json.Unmarshal(resp.Body(), &user); err != nil {
		return types.User{}, err
	}
	return user, nil
}

// GetProfile fetches the full profile of a user in a guild context.
func GetProfile(gateway *Gateway, userID string, guildID string) (types.User, error) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("GET")
	setCommonHeaders(req, gateway, fmt.Sprintf("https://discord.com/channels/%s", guildID))
	req.SetRequestURI(fmt.Sprintf("https://discord.com/api/v9/users/%s/profile?guild_id=%s", userID, guildID))

	if err := requestClient.Do(req, resp); err != nil {
		return types.User{}, err
	}
	if !isSuccess(resp) {
		return types.User{}, parseError(resp)
	}

	var profile struct {
		User types.User `json:"user"`
	}
	if err := json.Unmarshal(resp.Body(), &profile); err != nil {
		return types.User{}, err
	}
	return profile.User, nil
}

// ModifyUsername changes the account's username. Requires the account password.
func ModifyUsername(gateway *Gateway, username string, password string) bool {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("PATCH")
	req.Header.SetContentType("application/json")
	setCommonHeaders(req, gateway, "https://discord.com/channels/@me")
	req.SetRequestURI("https://discord.com/api/v9/users/@me")
	if err := setJSONBody(req, map[string]string{"username": username, "password": password}); err != nil {
		fmt.Println("Error:", err)
		return false
	}

	if err := requestClient.Do(req, resp); err != nil {
		fmt.Println("Error:", err)
		return false
	}
	return isSuccess(resp)
}

// SetStatus sets the online status. Valid values: "online", "idle", "dnd", "invisible".
func SetStatus(gateway *Gateway, status string) bool {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("PATCH")
	req.Header.SetContentType("application/json")
	setCommonHeaders(req, gateway, "https://discord.com/channels/@me")
	req.SetRequestURI("https://discord.com/api/v9/users/@me/settings")
	if err := setJSONBody(req, map[string]string{"status": status}); err != nil {
		fmt.Println("Error:", err)
		return false
	}

	if err := requestClient.Do(req, resp); err != nil {
		fmt.Println("Error:", err)
		return false
	}
	return isSuccess(resp)
}

// SetCustomStatus sets a custom status message and optional emoji.
// Pass an empty string for emoji to set a text-only status.
func SetCustomStatus(gateway *Gateway, text string, emoji string) bool {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("PATCH")
	req.Header.SetContentType("application/json")
	setCommonHeaders(req, gateway, "https://discord.com/channels/@me")
	req.SetRequestURI("https://discord.com/api/v9/users/@me/settings")

	status := map[string]string{"text": text}
	if emoji != "" {
		status["emoji_name"] = emoji
	}
	if err := setJSONBody(req, map[string]any{"custom_status": status}); err != nil {
		fmt.Println("Error:", err)
		return false
	}

	if err := requestClient.Do(req, resp); err != nil {
		fmt.Println("Error:", err)
		return false
	}
	return isSuccess(resp)
}

// ClearCustomStatus removes the custom status.
func ClearCustomStatus(gateway *Gateway) bool {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("PATCH")
	req.Header.SetContentType("application/json")
	setCommonHeaders(req, gateway, "https://discord.com/channels/@me")
	req.SetRequestURI("https://discord.com/api/v9/users/@me/settings")
	req.SetBodyString(`{"custom_status":null}`)

	if err := requestClient.Do(req, resp); err != nil {
		fmt.Println("Error:", err)
		return false
	}
	return isSuccess(resp)
}

// SetNickname changes the account's nickname in a guild.
// Pass an empty string to reset the nickname.
func SetNickname(gateway *Gateway, guildID string, nickname string) bool {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("PATCH")
	req.Header.SetContentType("application/json")
	setCommonHeaders(req, gateway, fmt.Sprintf("https://discord.com/channels/%s", guildID))
	req.SetRequestURI("https://discord.com/api/v9/guilds/" + guildID + "/members/@me")
	if err := setJSONBody(req, map[string]string{"nick": nickname}); err != nil {
		fmt.Println("Error:", err)
		return false
	}

	if err := requestClient.Do(req, resp); err != nil {
		fmt.Println("Error:", err)
		return false
	}
	return isSuccess(resp)
}

// SendFriendRequest sends a friend request to a user by username.
func SendFriendRequest(gateway *Gateway, username string) bool {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("POST")
	req.Header.SetContentType("application/json")
	setCommonHeaders(req, gateway, "https://discord.com/channels/@me")
	req.SetRequestURI("https://discord.com/api/v9/users/@me/relationships")
	if err := setJSONBody(req, map[string]any{"username": username, "discriminator": nil}); err != nil {
		fmt.Println("Error:", err)
		return false
	}

	if err := requestClient.Do(req, resp); err != nil {
		fmt.Println("Error:", err)
		return false
	}
	return isSuccess(resp)
}

// RemoveFriend removes a friend or cancels an outgoing friend request by user ID.
func RemoveFriend(gateway *Gateway, userID string) bool {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("DELETE")
	setCommonHeaders(req, gateway, "https://discord.com/channels/@me")
	req.SetRequestURI("https://discord.com/api/v9/users/@me/relationships/" + userID)

	if err := requestClient.Do(req, resp); err != nil {
		fmt.Println("Error:", err)
		return false
	}
	return isSuccess(resp)
}

// BlockUser blocks a user by ID.
func BlockUser(gateway *Gateway, userID string) bool {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod("PUT")
	req.Header.SetContentType("application/json")
	setCommonHeaders(req, gateway, "https://discord.com/channels/@me")
	req.SetRequestURI("https://discord.com/api/v9/users/@me/relationships/" + userID)
	req.SetBodyString(`{"type":2}`)

	if err := requestClient.Do(req, resp); err != nil {
		fmt.Println("Error:", err)
		return false
	}
	return isSuccess(resp)
}
