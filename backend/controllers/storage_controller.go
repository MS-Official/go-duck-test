package controllers

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/internal/storage"
)

type StorageController struct{}

func (ctrl *StorageController) Upload(c *gin.Context) {
	if len(storage.Providers) == 0 {
		c.JSON(http.StatusNotImplemented, gin.H{"error": "No storage providers enabled"})
		return
	}

	providerName := c.Query("provider")
	if providerName == "" {
		for k := range storage.Providers {
			providerName = k
			break
		}
	}

	provider, exists := storage.Providers[providerName]
	if !exists {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Requested storage provider is not enabled: " + providerName})
		return
	}

	file, header, err := c.Request.FormFile("file")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "No file uploaded (form-data: 'file')"})
		return
	}
	defer file.Close()

	// Optional precise structured folder path mapping
	folder := c.PostForm("folder")

	data, err := io.ReadAll(file)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to read file"})
		return
	}

	timestamp := time.Now().UnixNano()
	var key string
	if folder != "" {
		folder = strings.Trim(folder, "/")
		key = fmt.Sprintf("%s/%d_%s", folder, timestamp, header.Filename)
	} else {
		key = fmt.Sprintf("%d_%s", timestamp, header.Filename)
	}

	_, err = provider.Upload(c.Request.Context(), key, data)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	appConfig := config.GetConfig()
	prefix := "/api"
	if appConfig != nil && appConfig.GoDuck.Server.REST.ApiPathPrefix != "" {
		prefix = appConfig.GoDuck.Server.REST.ApiPathPrefix
	}

	c.JSON(http.StatusOK, gin.H{
		"message":  "Upload successful",
		"key":      key,
		"provider": providerName,
		"url":      fmt.Sprintf("%s/storage/download/%s?provider=%s", prefix, key, providerName),
	})
}

func (ctrl *StorageController) Download(c *gin.Context) {
	if len(storage.Providers) == 0 {
		c.JSON(http.StatusNotImplemented, gin.H{"error": "No storage providers enabled"})
		return
	}

	key := c.Param("key")
	key = strings.TrimPrefix(key, "/")

	prefixes := []string{"sftp:/", "s3:/", "gs:/", "gh:/"}
	for _, p := range prefixes {
		if strings.HasPrefix(key, p) {
			parts := strings.Split(key, "/")
			if len(parts) > 0 {
				key = parts[len(parts)-1]
			}
			break
		}
	}

	providerName := c.Query("provider")
	if providerName == "" {
		for k := range storage.Providers {
			providerName = k
			break
		}
	}

	provider, exists := storage.Providers[providerName]
	if !exists {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Requested storage provider is not enabled: " + providerName})
		return
	}

	data, err := provider.Download(c.Request.Context(), key)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}

	contentType := http.DetectContentType(data)
	c.Data(http.StatusOK, contentType, data)
}

func (ctrl *StorageController) CrossScanDownload(c *gin.Context) {
	if len(storage.Providers) == 0 {
		c.JSON(http.StatusNotImplemented, gin.H{"error": "No storage providers enabled"})
		return
	}

	key := c.Param("key")
	key = strings.TrimPrefix(key, "/")

	prefixes := []string{"sftp:/", "s3:/", "gs:/", "gh:/"}
	for _, p := range prefixes {
		if strings.HasPrefix(key, p) {
			parts := strings.Split(key, "/")
			if len(parts) > 0 {
				key = parts[len(parts)-1]
			}
			break
		}
	}

	// Distributed Cross-Scan: Iterate over every single active data lake node until the file is found
	for pName, provider := range storage.Providers {
		data, err := provider.Download(c.Request.Context(), key)
		if err == nil && len(data) > 0 {
			// File successfully located in this provider!
			contentType := http.DetectContentType(data)
			
			// Expose which node successfully returned the payload
			c.Header("X-Storage-Provider-Found", pName)
			c.Data(http.StatusOK, contentType, data)
			return
		}
	}

	c.JSON(http.StatusNotFound, gin.H{"error": "Cross-Scan Failed: File not found across any active storage providers"})
}
