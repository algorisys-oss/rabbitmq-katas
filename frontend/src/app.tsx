import { createSignal, For, Show } from "solid-js";
import MarkdownRenderer from "./markdown-renderer";

const exercises = [
  { id: 1, title: "Fundamentals" },
  { id: 2, title: "Queues" },
  { id: 3, title: "Exchanges and Bindings" },
  { id: 4, title: "Work Queues" },
  { id: 5, title: "Publish / Subscribe" },
  { id: 6, title: "Routing" },
  { id: 7, title: "Topics" },
  { id: 8, title: "Request / Reply" },
  { id: 9, title: "Message Properties" },
  { id: 10, title: "Acknowledgments and Confirms" },
  { id: 11, title: "Dead Letter Exchanges" },
  { id: 12, title: "TTL and Expiration" },
  { id: 13, title: "Alternate Exchanges" },
  { id: 14, title: "Priority Queues" },
  { id: 15, title: "Persistence and Durability" },
  { id: 16, title: "Reliability Under Failure" },
  { id: 17, title: "Quorum Queues" },
  { id: 18, title: "Streams" },
  { id: 19, title: "Clustering and Federation" },
  { id: 20, title: "Management and Observability" },
];

function App() {
  const [selectedExercise, setSelectedExercise] = createSignal(1);
  const [output, setOutput] = createSignal("");
  const [running, setRunning] = createSignal(false);

  const currentExercise = () =>
    exercises.find((e) => e.id === selectedExercise());

  async function runExercise() {
    const id = selectedExercise();
    setRunning(true);
    setOutput(`Running exercise ${id}...`);

    try {
      const res = await fetch(`/api/exercises/${id}/run`, { method: "POST" });
      if (!res.ok) {
        const text = await res.text();
        setOutput(`Error (${res.status}): ${text}`);
        return;
      }
      const data = await res.json();
      setOutput(
        typeof data.output === "string"
          ? data.output
          : JSON.stringify(data, null, 2)
      );
    } catch (err: any) {
      setOutput(`Failed to connect: ${err.message}`);
    } finally {
      setRunning(false);
    }
  }

  return (
    <div class="flex h-screen">
      {/* Sidebar */}
      <aside class="w-72 shrink-0 bg-slate-900 border-r border-slate-700 overflow-y-auto">
        <div class="p-4 border-b border-slate-700">
          <h1 class="text-lg font-bold text-amber-400 tracking-wide">
            rabbitmq-katas
          </h1>
          <p class="text-xs text-slate-400 mt-1">Exercise Runner</p>
        </div>
        <nav class="p-2">
          <For each={exercises}>
            {(exercise) => (
              <button
                class={`w-full text-left px-3 py-2 rounded text-sm mb-0.5 transition-colors ${
                  selectedExercise() === exercise.id
                    ? "bg-amber-500/20 text-amber-300 font-medium"
                    : "text-slate-300 hover:bg-slate-800 hover:text-white"
                }`}
                onClick={() => setSelectedExercise(exercise.id)}
              >
                <span class="text-slate-500 mr-2 font-mono text-xs">
                  {String(exercise.id).padStart(2, "0")}
                </span>
                {exercise.title}
              </button>
            )}
          </For>
        </nav>
      </aside>

      {/* Main content */}
      <main class="flex-1 flex flex-col overflow-hidden">
        {/* Header */}
        <header class="flex items-center justify-between px-6 py-4 border-b border-slate-700 bg-slate-900/50">
          <div>
            <h2 class="text-xl font-semibold text-white">
              <Show when={currentExercise()}>
                <span class="text-amber-400 font-mono mr-2">
                  #{String(currentExercise()!.id).padStart(2, "0")}
                </span>
                {currentExercise()!.title}
              </Show>
            </h2>
          </div>
          <button
            class="px-5 py-2 bg-amber-500 hover:bg-amber-400 disabled:bg-slate-600 disabled:text-slate-400 text-slate-900 font-semibold rounded transition-colors text-sm"
            onClick={runExercise}
            disabled={running()}
          >
            {running() ? "Running..." : "Run"}
          </button>
        </header>

        {/* Content area */}
        <div class="flex-1 flex flex-col overflow-hidden">
          {/* Exercise description area */}
          <div class="flex-1 overflow-y-auto p-6">
            <MarkdownRenderer
              text={`Exercise ${selectedExercise()}: ${currentExercise()?.title ?? ""}\n\nSelect an exercise and click Run to execute it against the backend.`}
            />
          </div>

          {/* Output console */}
          <div class="h-64 shrink-0 border-t border-slate-700 bg-slate-950 flex flex-col">
            <div class="flex items-center justify-between px-4 py-2 border-b border-slate-800">
              <span class="text-xs font-semibold text-slate-400 uppercase tracking-wider">
                Output
              </span>
              <button
                class="text-xs text-slate-500 hover:text-slate-300 transition-colors"
                onClick={() => setOutput("")}
              >
                Clear
              </button>
            </div>
            <pre class="flex-1 overflow-y-auto p-4 text-sm text-green-400 font-mono whitespace-pre-wrap">
              {output() || "No output yet. Click Run to execute the exercise."}
            </pre>
          </div>
        </div>
      </main>
    </div>
  );
}

export default App;
