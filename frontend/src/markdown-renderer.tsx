import { Component } from "solid-js";

// Simple markdown renderer that displays pre-formatted text.
// TODO: Enhance with a proper markdown parser (e.g., marked, remark)
// to support headings, lists, code blocks, links, etc.

interface MarkdownRendererProps {
  text: string;
}

const MarkdownRenderer: Component<MarkdownRendererProps> = (props) => {
  return (
    <div class="prose prose-invert max-w-none">
      <pre class="whitespace-pre-wrap text-slate-300 text-sm font-sans leading-relaxed">
        {props.text}
      </pre>
    </div>
  );
};

export default MarkdownRenderer;
