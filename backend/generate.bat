@echo off
setlocal enabledelayedexpansion

:: 1. Detect Path
for /f "delims=" %%i in ('go env GOPATH') do set GOPATH=%%i
set PATH=%PATH%;%GOPATH%\bin

where protoc-gen-go >nul 2>nul
if %errorlevel% neq 0 (
    echo Installing protoc-gen-go...
    go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
)
where protoc-gen-go-grpc >nul 2>nul
if %errorlevel% neq 0 (
    echo Installing protoc-gen-go-grpc...
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
)

if not exist "third_party\google\api\annotations.proto" (
    echo Error: third_party\google\api\*.proto is missing. These ship with every
    echo    go-duck create / import-gdl run -- if this is a fresh checkout, make sure
    echo    third_party\ was committed, or re-run the generator.
    exit /b 1
)
if not exist "third_party\google\api\http.proto" (
    echo Error: third_party\google\api\*.proto is missing. These ship with every
    echo    go-duck create / import-gdl run -- if this is a fresh checkout, make sure
    echo    third_party\ was committed, or re-run the generator.
    exit /b 1
)

echo Compiling API Layer...
where protoc >nul 2>nul
if %errorlevel% neq 0 (
    echo Error: 'protoc' not found. Please install protobuf and add it to your PATH.
    exit /b 1
)

if exist api\v1\*.proto (
    protoc --proto_path=. --proto_path=./api --proto_path=./third_party --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. api\v1\*.proto
    if !errorlevel! neq 0 (
        echo Error: Failed to compile api\v1 protos
        exit /b 1
    )
)
if exist api\*.proto (
    protoc --proto_path=. --proto_path=./api --proto_path=./third_party --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. api\*.proto
    if !errorlevel! neq 0 (
        echo Error: Failed to compile api protos
        exit /b 1
    )
)

echo Protos compiled successfully!
