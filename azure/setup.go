package azure

import (
	"encoding/json"

	"github.com/ligustah/wings/cloud"
)

// Actions are what the coordinator's service principal needs in its resource
// group: to create, find, probe and delete VMs with their disks, network
// interfaces and public IPs, push SSH keys with a run command, and keep the
// shared network and SSH security group.
var Actions = []string{
	"Microsoft.Compute/disks/delete",
	"Microsoft.Compute/disks/read",
	"Microsoft.Compute/disks/write",
	"Microsoft.Compute/virtualMachines/delete",
	"Microsoft.Compute/virtualMachines/instanceView/read",
	"Microsoft.Compute/virtualMachines/read",
	"Microsoft.Compute/virtualMachines/runCommand/action",
	"Microsoft.Compute/virtualMachines/write",
	"Microsoft.Network/networkInterfaces/delete",
	"Microsoft.Network/networkInterfaces/join/action",
	"Microsoft.Network/networkInterfaces/read",
	"Microsoft.Network/networkInterfaces/write",
	"Microsoft.Network/networkSecurityGroups/join/action",
	"Microsoft.Network/networkSecurityGroups/read",
	"Microsoft.Network/networkSecurityGroups/write",
	"Microsoft.Network/publicIPAddresses/delete",
	"Microsoft.Network/publicIPAddresses/join/action",
	"Microsoft.Network/publicIPAddresses/read",
	"Microsoft.Network/publicIPAddresses/write",
	"Microsoft.Network/virtualNetworks/read",
	"Microsoft.Network/virtualNetworks/subnets/join/action",
	"Microsoft.Network/virtualNetworks/subnets/read",
	"Microsoft.Network/virtualNetworks/subnets/write",
	"Microsoft.Network/virtualNetworks/write",
	"Microsoft.Resources/subscriptions/resourceGroups/read",
}

// SubscriptionActions are what it needs across the subscription: reading which
// VM sizes it may have, and where.
var SubscriptionActions = []string{"Microsoft.Compute/skus/read"}

// Setup is the az CLI commands that make a service principal called name
// holding [Actions] in resource group rg, made in location, and
// [SubscriptionActions] in subscription, each through a custom role. Its
// credentials are written to keyFile, for -azure.credentials.
func Setup(subscription, rg, location, name, keyFile string) []cloud.Step {
	sub := "/subscriptions/" + subscription
	group := sub + "/resourceGroups/" + rg
	coordinator, sizes := name+"Coordinator", name+"SizeReader"
	role := func(roleName, why string, actions []string, scope string) string {
		b, _ := json.MarshalIndent(map[string]any{
			"Name": roleName, "IsCustom": true, "Description": "wings: " + why,
			"Actions": actions, "AssignableScopes": []string{scope},
		}, "", "  ")
		return string(b) + "\n"
	}
	roleStep := func(roleName, why string, actions []string, scope string) cloud.Step {
		file := roleName + ".json"
		return cloud.Step{
			Why:  "a custom role to " + why,
			File: file, Content: role(roleName, why, actions, scope),
			Argv:     []string{"az", "role", "definition", "create", "--role-definition", "@" + file},
			IfExists: []string{"az", "role", "definition", "update", "--role-definition", "@" + file},
		}
	}
	return []cloud.Step{
		{
			Why:  "the resource group wings keeps its VMs in",
			Argv: []string{"az", "group", "create", "--subscription", subscription, "--name", rg, "--location", location},
		},
		roleStep(coordinator, "run worker VMs in "+rg, Actions, group),
		roleStep(sizes, "read the VM sizes the subscription may have", SubscriptionActions, sub),
		{
			Why: "the service principal wings runs as, holding the first role in " + rg +
				"; its credentials go to " + keyFile + ", for -azure.credentials",
			Argv: []string{"az", "ad", "sp", "create-for-rbac", "--name", name,
				"--role", coordinator, "--scopes", group, "--output", "json"},
			Output: keyFile,
		},
		{
			Why:  "its application id",
			Argv: []string{"az", "ad", "sp", "list", "--display-name", name, "--query", "[0].appId", "--output", "tsv"},
			Sets: "APP_ID",
		},
		{
			Why: "grant it the second role across the subscription",
			Argv: []string{"az", "role", "assignment", "create", "--assignee", "$APP_ID",
				"--role", sizes, "--scope", sub},
		},
	}
}
