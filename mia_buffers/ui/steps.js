// A buffer's six steps: which step a stage is, which step a buffer may show, and the words the list says. No DOM.
export const STEPS = ["define", "datasets", "prepare", "plan", "source", "serve"];
export const STEP_TITLES = {
  define: "Define",
  datasets: "Datasets",
  prepare: "Prepare",
  plan: "Plan",
  source: "Source",
  serve: "Serve",
};
// a stage a round works or waits at is the step of that work (mia_buffers.config.STAGE_ACTIONS)
const STEP_OF = {
  planning: "plan",
  "plan-review": "plan",
  sourcing: "source",
  staged: "source",
  ready: "serve",
  idle: "serve",
};
// The step a saved buffer is on. Every stage it rests at is Prepare: that is where it waits for the person.
export const stepOf = stage => STEP_OF[stage] || "prepare";
// The furthest step a buffer may show: its stage's, or Datasets while it is not saved (it has no stage yet).
const reach = stage => (stage == null ? "datasets" : stepOf(stage));
// The furthest step of a version the buffer's stage is not about: the step of the version's own stage, else Source
// for one whose datasets were registered and Plan for one that only planned.
export const versionReach = (stage, registered) => STEP_OF[stage] || (registered ? "source" : "plan");
// The step to show when the address asks for one: a step already passed, never one ahead. Asked for none, or for
// one ahead, a saved buffer shows the furthest step and an unsaved one its first. `far`: the furthest step, which
// is the stage's unless the version shown has its own (`versionReach`).
export function stepToShow(stage, asked, far = reach(stage)) {
  const home = stage == null ? "define" : far;
  return STEPS.includes(asked) && STEPS.indexOf(asked) <= STEPS.indexOf(far) ? asked : home;
}
// The strip: each step as the one shown (`here`), one that can be opened (`done`) or one not reached (`ahead`).
export const stripOf = (stage, shown, far = reach(stage)) =>
  STEPS.map((step, index) => ({
    step,
    state: step === shown ? "here" : index <= STEPS.indexOf(far) ? "done" : "ahead",
  }));
// Whether the definition can change: an unsaved buffer (no subject), or a stage that takes `edit`.
export const editable = subject => !subject || subject.actions.includes("edit");
// What the Buffers list says a buffer is doing.
export const statusWord = subject =>
  subject.shelved
    ? "shelved"
    : stepOf(subject.stage) === "serve"
      ? "serving"
      : subject.status === "not started"
        ? "saved, not started"
        : subject.status === "done"
          ? subject.stage
          : subject.status;
