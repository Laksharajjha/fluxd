import React from 'react';
import { MotionConfig } from 'framer-motion';
import { Navbar } from './components/Navbar';
import { HeroArchitecture } from './components/HeroArchitecture';
import { WireFrameSimulator } from './components/WireFrameSimulator';
import { ConcurrencyVisualizer } from './components/ConcurrencyVisualizer';
import { BottleneckDeepDive } from './components/BottleneckDeepDive';
import { TradeoffsMatrix } from './components/TradeoffsMatrix';

export const App: React.FC = () => {
  return (
    <MotionConfig reducedMotion="user">
      <div id="top" className="min-h-screen bg-[#0B0B0B] text-[#F4F4F6]">
        <Navbar />
        <main>
          <HeroArchitecture />
          <WireFrameSimulator />
          <ConcurrencyVisualizer />
          <BottleneckDeepDive />
          <TradeoffsMatrix />
        </main>
        <footer className="border-t border-[#222226] bg-[#0B0B0B] py-8">
          <div className="mx-auto flex max-w-6xl flex-col justify-between gap-4 px-4 font-mono text-xs text-[#71717A] sm:flex-row sm:items-center sm:px-6">
            <div>
              <span className="font-semibold text-[#E4E4E7]">fluxd</span> · Go 1.25 standard library
              only · RESP2 + HTTP + CRC32 WAL
            </div>
            <div className="flex items-center gap-4">
              <a
                href="https://github.com/Laksharajjha/fluxd"
                target="_blank"
                rel="noreferrer"
                className="text-[#A1A1AA] transition-colors hover:text-[#F5B700]"
              >
                github.com/Laksharajjha/fluxd
              </a>
              <a href="#top" className="text-[#71717A] transition-colors hover:text-[#F4F4F6]">
                Back to top
              </a>
            </div>
          </div>
        </footer>
      </div>
    </MotionConfig>
  );
};

export default App;
