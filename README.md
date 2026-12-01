# minetric-go

Go client for the [Minetric](https://minetric.com) API. Standard library only, Go 1.23+.

```sh
go get github.com/qore-games/minetric-go
```

```go
client, err := minetric.New(minetric.Options{APIKey: os.Getenv("MINETRIC_API_KEY")})
if err != nil {
	log.Fatal(err)
}
defer client.Close(ctx) // sends what's queued

player := minetric.Player{ID: uuid, Name: "Notch"}
client.Track(minetric.Joined(player, minetric.JoinedData{Host: host, IP: ip, Auth: minetric.AuthAuthenticated}))

res, err := client.Partners(ctx, "", etag)  // res.NotModified while etag is current
state, err := client.Player(ctx, "", uuid)  // CodeUnknownPlayer if Minetric hasn't seen them
claim, err := client.Claim(ctx, "", uuid)   // give the reward only if claim.Status == minetric.ClaimClaimed
```

Events are sent in batches by one goroutine and retried with their ids, so nothing counts twice. Set `Options.Store`
to keep what can't be delivered across restarts. Keep the API key on your servers.

API reference: [minetric.com/docs/api](https://minetric.com/docs/api)

MIT · [Qore Games](https://qore.games)
