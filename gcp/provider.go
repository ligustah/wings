package gcp

import (
	"encoding/json"
	"errors"
	"flag"
	"os"

	"github.com/ligustah/wings"
)

// Importing this package registers the "gcp" provider, so a program can select
// it with `-target remote -provider gcp` while naming no cloud in its own code.
func init() { wings.RegisterProvider(&provider{}) }

type provider struct {
	project     string
	zone        string
	machineType string
	image       string
	diskGB      int64
	preemptible bool
	namePrefix  string
	user        string
}

func (p *provider) Name() string { return "gcp" }

// Flags registers -gcp.project, -gcp.zone and the rest under a "gcp." prefix.
func (p *provider) Flags(fs *flag.FlagSet) {
	fs.StringVar(&p.project, "project", "", "GCP project id (default from GOOGLE_CLOUD_PROJECT or the GOOGLE_APPLICATION_CREDENTIALS key)")
	fs.StringVar(&p.zone, "zone", "", "GCP zone, e.g. europe-west1-b (required for -provider gcp)")
	fs.StringVar(&p.machineType, "machine-type", "", "machine type (default e2-standard-4)")
	fs.StringVar(&p.image, "image", "", "source image (default the latest Debian 12)")
	fs.Int64Var(&p.diskGB, "disk-gb", 0, "boot disk size in GB (default 50)")
	fs.BoolVar(&p.preemptible, "spot", true,
		"use preemptible Spot instances: much cheaper, reclaimable mid-job, and the "+
			"default; pass -gcp.spot=false for on-demand")
	fs.StringVar(&p.namePrefix, "name-prefix", "", "prefix for instance names (default wings)")
	fs.StringVar(&p.user, "user", "", "Linux account to create and connect as (default wings)")
}

const projectHint = " (or set GOOGLE_CLOUD_PROJECT, or point GOOGLE_APPLICATION_CREDENTIALS at a service-account key)"

func (p *provider) New() (wings.Provisioner, error) {
	if p.project == "" {
		p.project = inferProject()
	}
	switch {
	case p.project == "" && p.zone == "":
		return nil, errors.New("-gcp.project and -gcp.zone are required" + projectHint)
	case p.project == "":
		return nil, errors.New("-gcp.project is required" + projectHint)
	case p.zone == "":
		return nil, errors.New("-gcp.zone is required")
	}

	return New(Config{
		Project:     p.project,
		Zone:        p.zone,
		MachineType: p.machineType,
		SourceImage: p.image,
		DiskSizeGB:  p.diskGB,
		Preemptible: p.preemptible,
		NamePrefix:  p.namePrefix,
		User:        p.user,
	}), nil
}

// inferProject finds the project the environment names when no flag does: the
// variables Google's SDKs read, then the project of the service-account key
// GOOGLE_APPLICATION_CREDENTIALS points at. Empty when none says.
func inferProject() string {
	for _, v := range []string{"GOOGLE_CLOUD_PROJECT", "CLOUDSDK_CORE_PROJECT"} {
		if p := os.Getenv(v); p != "" {
			return p
		}
	}
	path := os.Getenv("GOOGLE_APPLICATION_CREDENTIALS")
	if path == "" {
		return ""
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	var key struct {
		ProjectID string `json:"project_id"`
	}
	if json.Unmarshal(b, &key) != nil {
		return ""
	}
	return key.ProjectID
}
