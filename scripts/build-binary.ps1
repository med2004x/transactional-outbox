$env:CGO_ENABLED = "0"
$env:GOOS = "linux"
$env:GOARCH = "amd64"

New-Item -ItemType Directory -Force -Path dist | Out-Null
go build -mod=vendor -o dist/transactional-outbox ./src/cmd/api
