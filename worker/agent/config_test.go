package agent

import (
	"os"
	"path/filepath"
	"testing"
)

func TestConfigRequiresAddressAbsoluteFilesAndSerialCapacity(t *testing.T) {
	dir := t.TempDir()
	material := filepath.Join(dir, "material.pem")
	if os.WriteFile(material, []byte("synthetic-not-a-key"), 0600) != nil {
		t.Fatal("write")
	}
	base := Config{WorkerID: "worker-01", GatewayAddress: "127.0.0.1:443", ServerName: "gateway.test", CATLSCertFile: material, ClientCertFile: material, ClientKeyFile: material}
	if err := base.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, addr := range []string{"", "127.0.0.1", "dns:///gateway:443", "127.0.0.1:0", "http://host:443", "host:99999"} {
		c := base
		c.GatewayAddress = addr
		if c.Validate() == nil {
			t.Fatalf("bad address accepted: %s", addr)
		}
	}
	c := base
	c.MaxConcurrentTasks = 2
	if c.Validate() == nil {
		t.Fatal("unsupported concurrency accepted")
	}
	c = base
	c.ClientKeyFile = "relative.pem"
	if c.Validate() == nil {
		t.Fatal("relative path accepted")
	}
}
