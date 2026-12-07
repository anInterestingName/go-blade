variable "IMAGE_REGISTRY" {
  default = "ghcr.io/aninterestingname/go-blade"
}

variable "IMAGE_TAG" {
  default = "ci"
}

variable "PLATFORMS" {
  default = "linux/amd64"
}

variable "SOURCE_URL" {
  default = "https://github.com/anInterestingName/go-blade"
}

variable "REVISION" {
  default = ""
}

variable "CREATED" {
  default = ""
}

variable "GOPROXY" {
  default = "https://proxy.golang.org,direct"
}

variable "USE_GHA_CACHE" {
  default = ""
}

group "default" {
  targets = ["all"]
}

group "all" {
  targets = [
    "gateway",
    "auth",
    "system",
    "desk",
    "resource",
    "ai",
    "commerce",
    "vpn",
    "migrate",
    "rpc-bootstrap",
    "nacos-publish",
  ]
}

group "core" {
  targets = [
    "gateway",
    "auth",
    "system",
    "desk",
    "resource",
    "ai",
    "commerce",
    "migrate",
    "rpc-bootstrap",
    "nacos-publish",
  ]
}

target "_common" {
  context    = "."
  dockerfile = "Dockerfile"
  platforms  = split(",", PLATFORMS)
  args = {
    GOPROXY = GOPROXY
  }
  labels = {
    "org.opencontainers.image.source"   = SOURCE_URL
    "org.opencontainers.image.version"  = IMAGE_TAG
    "org.opencontainers.image.revision" = REVISION
    "org.opencontainers.image.created"  = CREATED
  }
}

target "gateway" {
  inherits = ["_common"]
  args = {
    SERVICE_NAME = "gateway"
  }
  tags = ["${IMAGE_REGISTRY}/service-gateway:${IMAGE_TAG}"]
  labels = {
    "org.opencontainers.image.title" = "go-blade-service-gateway"
  }
  cache-from = USE_GHA_CACHE != "" ? [
    "type=gha,scope=go-blade-builder",
    "type=gha,scope=go-blade-gateway",
  ] : []
  cache-to = USE_GHA_CACHE != "" ? [
    "type=gha,mode=max,scope=go-blade-builder",
  ] : []
}

target "auth" {
  inherits = ["_common"]
  args = {
    SERVICE_NAME = "auth"
  }
  tags = ["${IMAGE_REGISTRY}/service-auth:${IMAGE_TAG}"]
  labels = {
    "org.opencontainers.image.title" = "go-blade-service-auth"
  }
  cache-from = USE_GHA_CACHE != "" ? [
    "type=gha,scope=go-blade-builder",
    "type=gha,scope=go-blade-auth",
  ] : []
  cache-to = USE_GHA_CACHE != "" ? [
    "type=gha,mode=min,scope=go-blade-auth",
  ] : []
}

target "system" {
  inherits = ["_common"]
  args = {
    SERVICE_NAME = "system"
  }
  tags = ["${IMAGE_REGISTRY}/service-system:${IMAGE_TAG}"]
  labels = {
    "org.opencontainers.image.title" = "go-blade-service-system"
  }
  cache-from = USE_GHA_CACHE != "" ? [
    "type=gha,scope=go-blade-builder",
    "type=gha,scope=go-blade-system",
  ] : []
  cache-to = USE_GHA_CACHE != "" ? [
    "type=gha,mode=min,scope=go-blade-system",
  ] : []
}

target "desk" {
  inherits = ["_common"]
  args = {
    SERVICE_NAME = "desk"
  }
  tags = ["${IMAGE_REGISTRY}/service-desk:${IMAGE_TAG}"]
  labels = {
    "org.opencontainers.image.title" = "go-blade-service-desk"
  }
  cache-from = USE_GHA_CACHE != "" ? [
    "type=gha,scope=go-blade-builder",
    "type=gha,scope=go-blade-desk",
  ] : []
  cache-to = USE_GHA_CACHE != "" ? [
    "type=gha,mode=min,scope=go-blade-desk",
  ] : []
}

target "resource" {
  inherits = ["_common"]
  args = {
    SERVICE_NAME = "resource"
  }
  tags = ["${IMAGE_REGISTRY}/service-resource:${IMAGE_TAG}"]
  labels = {
    "org.opencontainers.image.title" = "go-blade-service-resource"
  }
  cache-from = USE_GHA_CACHE != "" ? [
    "type=gha,scope=go-blade-builder",
    "type=gha,scope=go-blade-resource",
  ] : []
  cache-to = USE_GHA_CACHE != "" ? [
    "type=gha,mode=min,scope=go-blade-resource",
  ] : []
}

target "ai" {
  inherits = ["_common"]
  args = {
    SERVICE_NAME = "ai"
  }
  tags = ["${IMAGE_REGISTRY}/service-ai:${IMAGE_TAG}"]
  labels = {
    "org.opencontainers.image.title" = "go-blade-service-ai"
  }
  cache-from = USE_GHA_CACHE != "" ? [
    "type=gha,scope=go-blade-builder",
    "type=gha,scope=go-blade-ai",
  ] : []
  cache-to = USE_GHA_CACHE != "" ? [
    "type=gha,mode=min,scope=go-blade-ai",
  ] : []
}

target "commerce" {
  inherits = ["_common"]
  args = {
    SERVICE_NAME = "commerce"
  }
  tags = ["${IMAGE_REGISTRY}/service-commerce:${IMAGE_TAG}"]
  labels = {
    "org.opencontainers.image.title" = "go-blade-service-commerce"
  }
  cache-from = USE_GHA_CACHE != "" ? [
    "type=gha,scope=go-blade-builder",
    "type=gha,scope=go-blade-commerce",
  ] : []
  cache-to = USE_GHA_CACHE != "" ? [
    "type=gha,mode=min,scope=go-blade-commerce",
  ] : []
}

target "vpn" {
  inherits = ["_common"]
  args = {
    SERVICE_NAME = "vpn"
  }
  tags = ["${IMAGE_REGISTRY}/service-vpn:${IMAGE_TAG}"]
  labels = {
    "org.opencontainers.image.title" = "go-blade-service-vpn"
  }
  cache-from = USE_GHA_CACHE != "" ? [
    "type=gha,scope=go-blade-builder",
    "type=gha,scope=go-blade-vpn",
  ] : []
  cache-to = USE_GHA_CACHE != "" ? [
    "type=gha,mode=min,scope=go-blade-vpn",
  ] : []
}

target "migrate" {
  inherits = ["_common"]
  args = {
    SERVICE_NAME = "migrate"
  }
  tags = ["${IMAGE_REGISTRY}/blade-migrate:${IMAGE_TAG}"]
  labels = {
    "org.opencontainers.image.title" = "go-blade-migrate"
  }
  cache-from = USE_GHA_CACHE != "" ? [
    "type=gha,scope=go-blade-builder",
    "type=gha,scope=go-blade-migrate",
  ] : []
  cache-to = USE_GHA_CACHE != "" ? [
    "type=gha,mode=min,scope=go-blade-migrate",
  ] : []
}

target "rpc-bootstrap" {
  inherits = ["_common"]
  args = {
    SERVICE_NAME = "rpc-bootstrap"
  }
  tags = ["${IMAGE_REGISTRY}/rpc-bootstrap:${IMAGE_TAG}"]
  labels = {
    "org.opencontainers.image.title" = "go-blade-rpc-bootstrap"
  }
  cache-from = USE_GHA_CACHE != "" ? [
    "type=gha,scope=go-blade-builder",
    "type=gha,scope=go-blade-rpc-bootstrap",
  ] : []
  cache-to = USE_GHA_CACHE != "" ? [
    "type=gha,mode=min,scope=go-blade-rpc-bootstrap",
  ] : []
}

target "nacos-publish" {
  inherits = ["_common"]
  args = {
    SERVICE_NAME = "nacos-publish"
  }
  tags = ["${IMAGE_REGISTRY}/nacos-publish:${IMAGE_TAG}"]
  labels = {
    "org.opencontainers.image.title" = "go-blade-nacos-publish"
  }
  cache-from = USE_GHA_CACHE != "" ? [
    "type=gha,scope=go-blade-builder",
    "type=gha,scope=go-blade-nacos-publish",
  ] : []
  cache-to = USE_GHA_CACHE != "" ? [
    "type=gha,mode=min,scope=go-blade-nacos-publish",
  ] : []
}
