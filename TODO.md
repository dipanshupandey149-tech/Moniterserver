# Fix Live Data Disconnect - TODO

## Steps

- [x] 1. Fix `server.js` - Restore missing `for await` loop in `broadcastLiveData` logs IIFE
- [x] 2. Fix `src/components/App.tsx` - Change `onDetail` to `onSelectLog` on `LogsView`
- [x] 3. Fix `src/components/views/OverviewView.tsx` - Add `onKillProcess` prop and wire kill button
- [x] 4. Fix `src/components/App.tsx` - Pass `handleKillProcess` to `OverviewView`
- [x] 5. Fix `src/components/cards/StatsCard.tsx` - Fix `shadow` to `boxShadow` for TypeScript compliance
- [x] 6. Fix `server.js` - Map process data to `top`-like fields (PID, USER, PR, NI, VIRT, RES, SHR, S, %CPU, %MEM, TIME+, COMMAND)
- [x] 7. Fix `src/components/views/ProcessesView.tsx` - Redesign table to match `top` command columns
- [x] 8. Fix `src/components/views/OverviewView.tsx` - Update Process Hub mini table with `top`-like columns
- [x] 9. Test - Server starts, WebSocket connects, live metrics and process data stream correctly

