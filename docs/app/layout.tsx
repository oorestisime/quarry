import "@/app/global.css";
import { SiteAnalytics } from "@/components/site-analytics";
import { RootProvider } from "fumadocs-ui/provider/next";
import type { Metadata } from "next";
import type { ReactNode } from "react";

export const metadata: Metadata = {
  metadataBase: new URL("https://ch-quarry.vercel.app"),
  title: {
    default: "Quarry — ClickHouse query builder for TypeScript",
    template: "%s | Quarry",
  },
  description:
    "Build typed ClickHouse queries with PREWHERE, LIMIT BY and inferred result types. Keep your existing @clickhouse/client and inspect the SQL in your browser.",
  openGraph: { type: "website", siteName: "Quarry", images: ["/quarry-social.png"] },
  twitter: { card: "summary_large_image", images: ["/quarry-social.png"] },
};

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en" suppressHydrationWarning>
      <body className="flex flex-col min-h-screen">
        <RootProvider>{children}</RootProvider>
        {process.env.VERCEL_ENV === "production" && <SiteAnalytics />}
      </body>
    </html>
  );
}
