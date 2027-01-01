import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App";
import "./styles.css";

const demo = import.meta.env.VITE_POSTTRADE === "1";
const PostTrade = demo ? React.lazy(() => import("./PostTrade")) : null;

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    {demo && (
      <nav style={{ padding: 14, background: "white" }}>
        <a href="./">Market data</a> · <a href="?posttrade">Post-trade demo</a>
      </nav>
    )}
    {PostTrade && new URLSearchParams(location.search).has("posttrade") ? (
      <React.Suspense fallback="Loading portfolio…">
        <PostTrade />
      </React.Suspense>
    ) : (
      <App />
    )}
  </React.StrictMode>,
);
