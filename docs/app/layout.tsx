import "@/app/global.css";
import { RootProvider } from "fumadocs-ui/provider/next";
import type { Metadata } from "next";
import type { ReactNode } from "react";

export const metadata: Metadata = {
  metadataBase: new URL("https://ch-quarry.vercel.app"),
  title: {
    default: "Quarry — Check ClickHouse SQL and build typed queries",
    template: "%s | Quarry",
  },
  description:
    "Check existing ClickHouse SQL for silent mistakes or build typed queries in TypeScript with your existing ClickHouse client.",
  openGraph: {
    type: "website",
    siteName: "Quarry",
    title: "Quarry — Check ClickHouse SQL and build typed queries",
    description:
      "Try a ClickHouse SQL check in your browser and build the corrected query in TypeScript.",
    images: ["/logo-q.png"],
  },
};

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en" suppressHydrationWarning>
      <body className="flex flex-col min-h-screen">
        <RootProvider>{children}</RootProvider>
      </body>
    </html>
  );
}
