package cloud

// Step is one command that sets up a cloud identity for wings to run as.
type Step struct {
	// Why says what the step does.
	Why string
	// File, when set, is written with Content before Argv runs.
	File, Content string
	// Argv is the command, such as a gcloud or aws CLI call.
	Argv []string
	// Output, when set, is the file the command's output is written to.
	Output string
	// Sets, when set, names a variable that holds the command's output, trimmed;
	// a later argument "$NAME" stands for it.
	Sets string
	// IfExists, when set, runs instead of failing when Argv reports that what it
	// makes already exists; an empty IfExists with Skippable just goes on.
	IfExists  []string
	Skippable bool
}
