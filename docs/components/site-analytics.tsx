"use client";

import { Analytics } from "@vercel/analytics/next";

export function SiteAnalytics() {
  return (
    <Analytics
      beforeSend={(event) => {
        // Measure page visits only. Don't send search terms, fragments or editor contents.
        if (event.type !== "pageview") return null;
        const url = new URL(event.url);
        url.search = "";
        url.hash = "";
        return { ...event, url: url.href };
      }}
    />
  );
}
