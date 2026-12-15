import type { Config } from "tailwindcss";

export default {
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      fontFamily: {
        sans: ["Inter", "ui-sans-serif", "system-ui", "sans-serif"],
        mono: ["JetBrains Mono", "ui-monospace", "monospace"],
      },
      colors: {
        ink: "#090d18",
        panel: "#111827",
        line: "#202a3a",
        mint: "#55e6bd",
      },
    },
  },
  plugins: [],
} satisfies Config;
