package proto

import (
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	bladev1 "github.com/go-blade/api/proto/blade/v1"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// TestAllProtoFiles_Completeness 确保 api/proto 目录下除元模型 contract.proto 外的全部 .proto 文件均被 AllProtoFiles 收录且无重复。
func TestAllProtoFiles_Completeness(t *testing.T) {
	files := AllProtoFiles()
	if len(files) == 0 {
		t.Fatal("AllProtoFiles must not be empty")
	}

	registered := make(map[string]protoreflect.FileDescriptor, len(files))
	for i, fd := range files {
		if fd == nil {
			t.Fatalf("AllProtoFiles[%d] is nil", i)
		}
		p := filepath.ToSlash(fd.Path())
		if _, dup := registered[p]; dup {
			t.Fatalf("duplicate descriptor in AllProtoFiles: %s", p)
		}
		registered[p] = fd
	}

	metaProto := filepath.ToSlash(bladev1.File_api_proto_blade_v1_contract_proto.Path())
	if _, hasMeta := registered[metaProto]; hasMeta {
		t.Fatalf("AllProtoFiles must not include metamodel %s", metaProto)
	}

	var diskProtos []string
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".proto") {
			return nil
		}
		repoRel := "api/proto/" + filepath.ToSlash(path)
		if repoRel == metaProto {
			return nil
		}
		diskProtos = append(diskProtos, repoRel)
		return nil
	})
	if err != nil {
		t.Fatalf("walk api/proto failed: %v", err)
	}
	slices.Sort(diskProtos)

	for _, p := range diskProtos {
		fd, ok := registered[p]
		if !ok {
			t.Fatalf("proto file %s exists on disk but is missing from api/proto.AllProtoFiles()", p)
		}
		if fd.Services().Len() == 0 {
			t.Fatalf("service proto %s has 0 services", p)
		}
	}
	if len(registered) != len(diskProtos) {
		t.Fatalf("AllProtoFiles count (%d) does not match disk service proto count (%d)", len(registered), len(diskProtos))
	}
}
