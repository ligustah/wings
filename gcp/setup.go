package gcp

import (
	"strings"

	"github.com/ligustah/wings/cloud"
)

// Permissions are the IAM permissions the coordinator's credentials need in
// the project: to create, find, probe and delete instances with their boot
// disks, external IPs, labels and SSH keys, and to read machine types.
var Permissions = []string{
	"compute.disks.create",
	"compute.images.useReadOnly",
	"compute.instances.create",
	"compute.instances.delete",
	"compute.instances.get",
	"compute.instances.setLabels",
	"compute.instances.setMetadata",
	"compute.machineTypes.get",
	"compute.networks.use",
	"compute.networks.useExternalIp",
	"compute.subnetworks.use",
	"compute.subnetworks.useExternalIp",
	"compute.zoneOperations.get",
}

// APIs are the services the project must have enabled: Compute Engine, and
// Cloud Billing for the price catalog, which needs no permission of its own.
var APIs = []string{"compute.googleapis.com", "cloudbilling.googleapis.com"}

// Setup is the gcloud commands that make a service account called name in
// project holding exactly [Permissions], through a custom role. With keyFile
// set, the last writes a key for it there, for GOOGLE_APPLICATION_CREDENTIALS.
func Setup(project, name, keyFile string) []cloud.Step {
	role := strings.ReplaceAll(name, "-", "_") + "Coordinator"
	account := name + "@" + project + ".iam.gserviceaccount.com"
	perms := strings.Join(Permissions, ",")
	steps := []cloud.Step{
		{
			Why:  "enable the APIs wings calls",
			Argv: append([]string{"gcloud", "services", "enable", "--project", project}, APIs...),
		},
		{
			Why: "a custom role holding exactly what wings needs",
			Argv: []string{"gcloud", "iam", "roles", "create", role, "--project", project,
				"--title", "wings coordinator (" + name + ")", "--permissions", perms, "--stage", "GA"},
			IfExists: []string{"gcloud", "iam", "roles", "update", role, "--project", project, "--permissions", perms, "--quiet"},
		},
		{
			Why:       "the service account wings runs as",
			Argv:      []string{"gcloud", "iam", "service-accounts", "create", name, "--project", project, "--display-name", "wings coordinator"},
			Skippable: true,
		},
		{
			Why: "grant it the role",
			Argv: []string{"gcloud", "projects", "add-iam-policy-binding", project,
				"--member", "serviceAccount:" + account, "--role", "projects/" + project + "/roles/" + role,
				"--condition", "None", "--quiet"},
		},
	}
	if keyFile != "" {
		steps = append(steps, cloud.Step{
			Why:  "a key for it; point GOOGLE_APPLICATION_CREDENTIALS at the file",
			Argv: []string{"gcloud", "iam", "service-accounts", "keys", "create", keyFile, "--iam-account", account, "--project", project},
		})
	}
	return steps
}
