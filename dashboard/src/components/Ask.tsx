import { useState } from "react";
import { api } from "../api";

interface Message {
  role: "user" | "assistant";
  text: string;
}

export function Ask() {
  const [messages, setMessages] = useState<Message[]>([
    {
      role: "assistant",
      text: "Ask about spending, risk levels, or a specific transaction — e.g. \"how much on loan payments\" or \"show me flagged transactions\".",
    },
  ]);
  const [input, setInput] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function send() {
    const question = input.trim();
    if (!question || loading) return;
    setError(null);
    setInput("");
    setMessages((m) => [...m, { role: "user", text: question }]);
    setLoading(true);
    try {
      const answer = await api.ask(question);
      setMessages((m) => [...m, { role: "assistant", text: answer }]);
    } catch (e) {
      setError(String(e));
    } finally {
      setLoading(false);
    }
  }

  return (
    <div>
      <div className="page-header">
        <h1 className="page-title">Ask</h1>
      </div>
      <div className="card" style={{ maxWidth: 560 }}>
        <div className="chat-log">
          {messages.map((m, i) => (
            <div key={i} className={`chat-bubble ${m.role}`}>
              {m.text}
            </div>
          ))}
          {loading && <div className="chat-bubble assistant muted">Thinking…</div>}
        </div>
        {error && <p className="error-text">{error}</p>}
        <div className="chat-input-row">
          <input
            value={input}
            onChange={(e) => setInput(e.target.value)}
            onKeyDown={(e) => e.key === "Enter" && send()}
            maxLength={500}
            placeholder="Ask a question about your spending or risk"
          />
          <button className="btn btn-primary" onClick={send} disabled={loading}>
            Send
          </button>
        </div>
      </div>
    </div>
  );
}
