import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import '@fontsource-variable/inter';
import './i18n';            // bootstraps i18next; sets document.dir for RTL
import App from './App';
import { AppErrorBoundary } from './AppErrorBoundary';
import { ShareView } from './ShareView';
import { ThemeProvider } from './theme';
import { isTauri } from './tauri-dialog';
import { applyFontSize, getFontSize } from './font-size';
import './styles.css';

// Apply the saved UI font size before first paint so the app renders at the
// user's chosen size with no flash of the default.
applyFontSize(getFontSize());

const rootEl = document.getElementById('root');
if (!rootEl) {
    throw new Error('Root element #root not found');
}

// Standalone read-only share routes: /dive/<id> and /dash/<id>. Anything else
// is the full editor.
function safeDecodeShareId(raw: string): string | null {
    try {
        return decodeURIComponent(raw);
    } catch {
        return null;
    }
}

const shareMatch = window.location.pathname.match(/^\/(dive|dash)\/(.+?)\/?$/);
const shareId = shareMatch ? safeDecodeShareId(shareMatch[2]) : null;

createRoot(rootEl).render(
    <StrictMode>
        <ThemeProvider>
            <AppErrorBoundary>
                {shareMatch ? (
                    shareId === null ? (
                        <div role="alert" style={{ padding: 24, textAlign: 'center' }}>
                            Invalid share link.
                        </div>
                    ) : (
                        <ShareView kind={shareMatch[1] as 'dive' | 'dash'} id={shareId} />
                    )
                ) : (
                    <App />
                )}
            </AppErrorBoundary>
        </ThemeProvider>
    </StrictMode>,
);

// The Tauri window launches hidden (visible:false) so users never see a
// white flash or unstyled paint. Reveal it once the UI has rendered.
if (isTauri()) {
    const reveal = async () => {
        try {
            const { getCurrentWindow } = await import('@tauri-apps/api/window');
            const win = getCurrentWindow();
            await win.show();
            await win.setFocus();
        } catch {
            /* not in Tauri / API unavailable - window is already visible */
        }
    };
    // Two RAFs ≈ after first paint commit.
    requestAnimationFrame(() => requestAnimationFrame(() => void reveal()));
}
