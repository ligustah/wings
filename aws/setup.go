package aws

import (
	"encoding/json"

	"github.com/ligustah/wings/cloud"
)

// Actions are the IAM actions the coordinator's credentials need: to launch,
// find, probe and terminate instances with their security groups, tags and SSH
// keys, and to read instance types, Spot and list prices and the default AMI.
var Actions = []string{
	"ec2:AuthorizeSecurityGroupIngress",
	"ec2:CreateSecurityGroup",
	"ec2:CreateTags",
	"ec2:DeleteSecurityGroup",
	"ec2:DescribeInstanceTypes",
	"ec2:DescribeInstances",
	"ec2:DescribeSpotPriceHistory",
	"ec2:DescribeSubnets",
	"ec2:RunInstances",
	"ec2:TerminateInstances",
	"ec2-instance-connect:SendSSHPublicKey",
	"pricing:GetProducts",
	"ssm:GetParameter",
}

// Policy is an IAM policy document granting [Actions], and letting EC2 create
// the Spot service-linked role the first Spot launch in an account needs.
func Policy() string {
	doc := map[string]any{
		"Version": "2012-10-17",
		"Statement": []map[string]any{
			{"Sid": "Wings", "Effect": "Allow", "Action": Actions, "Resource": "*"},
			{
				"Sid": "SpotServiceLinkedRole", "Effect": "Allow", "Action": "iam:CreateServiceLinkedRole",
				"Resource":  "arn:aws:iam::*:role/aws-service-role/spot.amazonaws.com/AWSServiceRoleForEC2Spot",
				"Condition": map[string]any{"StringLike": map[string]string{"iam:AWSServiceName": "spot.amazonaws.com"}},
			},
		},
	}
	b, _ := json.MarshalIndent(doc, "", "  ")
	return string(b)
}

// Setup is the aws CLI commands that make an IAM user called name holding
// [Policy] inline. With keyFile set, the last writes an access key for it
// there, as the CLI prints it.
func Setup(name, keyFile string) []cloud.Step {
	policyFile := name + "-policy.json"
	steps := []cloud.Step{
		{
			Why:       "the IAM user wings runs as",
			Argv:      []string{"aws", "iam", "create-user", "--user-name", name},
			Skippable: true,
		},
		{
			Why:     "grant it exactly what wings needs",
			File:    policyFile,
			Content: Policy() + "\n",
			Argv: []string{"aws", "iam", "put-user-policy", "--user-name", name,
				"--policy-name", "wings-coordinator", "--policy-document", "file://" + policyFile},
		},
	}
	if keyFile != "" {
		steps = append(steps, cloud.Step{
			Why:    "an access key for it, written to " + keyFile + "; set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY from it",
			Argv:   []string{"aws", "iam", "create-access-key", "--user-name", name, "--output", "json"},
			Output: keyFile,
		})
	}
	return steps
}
