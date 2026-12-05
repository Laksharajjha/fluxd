import React, { useState } from 'react';

const NAV_LINKS = [
  { id: 'architecture', num: '01', label: 'Architecture' },
  { id: 'wire-codec', num: '02', label: 'Wire Codec' },
  { id: 'concurrency', num: '03', label: 'Concurrency' },
  { id: 'bottleneck', num: '04', label: 'Bottleneck' },
  { id: 'tradeoffs', num: '05', label: 'Tradeoffs' },
];

export const Navbar: React.FC = () => {
  const [copied, setCopied] = useState(false);

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText('go install github.com/Laksharajjha/fluxd/cmd/fluxd@latest');
      setCopied(true);
      setTimeout(() => setCopied(false), 1800);
    } catch {
      // Clipboard fallback ignored when blocked
    }
  };

  return (
    <header className="sticky top-0 z-50 border-b border-[#222226] bg-[#0B0B0B]/90 backdrop-blur-md">
      <div className="mx-auto flex h-14 max-w-6xl items-center justify-between px-4 sm:px-6">
        <a
          href="#top"
          className="flex items-center gap-2.5 font-mono text-sm font-semibold tracking-tight text-[#F4F4F6] hover:text-[#F5B700] transition-colors"
        >
          <span className="inline-flex h-5 w-5 items-center justify-center border border-[#F5B700]/60 bg-[#F5B700]/10 text-[10px] font-bold text-[#F5B700]">
            fx
          </span>
          <span>fluxd</span>
          <span className="hidden rounded border border-[#222226] bg-[#121214] px-1.5 py-0.5 text-[10px] font-normal text-[#A1A1AA] sm:inline-block">
            go1.25 · stdlib
          </span>
        </a>

        <nav aria-label="Primary sections" className="hidden items-center gap-5 md:flex">
          {NAV_LINKS.map((item) => (
            <a
              key={item.id}
              href={`#${item.id}`}
              className="group flex items-center gap-1.5 font-mono text-xs text-[#A1A1AA] transition-colors hover:text-[#F4F4F6]"
            >
              <span className="text-[#71717A] group-hover:text-[#F5B700]">{item.num}</span>
              <span>{item.label}</span>
            </a>
          ))}
        </nav>

        <div className="flex items-center gap-2.5">
          <button
            type="button"
            onClick={handleCopy}
            className="hidden items-center gap-2 rounded border border-[#222226] bg-[#121214] px-2.5 py-1 font-mono text-[11px] text-[#A1A1AA] transition-colors hover:border-[#3F3F46] hover:text-[#F4F4F6] lg:inline-flex"
            title="Copy go install command"
          >
            <span className="text-[#F5B700]">$</span>
            <span>go install ...@latest</span>
            <span className="rounded bg-[#1E1E24] px-1.5 py-0.5 text-[10px] text-[#E4E4E7]">
              {copied ? 'COPIED' : 'COPY'}
            </span>
          </button>

          <a
            href="https://github.com/Laksharajjha/fluxd"
            target="_blank"
            rel="noreferrer"
            className="inline-flex items-center gap-1.5 rounded border border-[#222226] bg-[#121214] px-3 py-1 font-mono text-xs font-medium text-[#F4F4F6] transition-colors hover:border-[#F5B700]/60 hover:text-[#F5B700]"
          >
            <svg viewBox="0 0 16 16" className="h-3.5 w-3.5 fill-current" aria-hidden="true">
              <path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0 0 16 8c0-4.42-3.58-8-8-8Z" />
            </svg>
            <span>GitHub</span>
          </a>
        </div>
      </div>
    </header>
  );
};
