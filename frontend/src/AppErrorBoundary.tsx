import { Component, type ErrorInfo, type ReactNode } from 'react';

interface Props {
    children: ReactNode;
}

interface State {
    error: Error | null;
}

export class AppErrorBoundary extends Component<Props, State> {
    state: State = { error: null };

    static getDerivedStateFromError(error: Error): State {
        return { error };
    }

    componentDidCatch(error: Error, info: ErrorInfo): void {
        console.error('Unhandled UI error:', error, info.componentStack);
    }

    render(): ReactNode {
        if (this.state.error) {
            return (
                <div
                    role="alert"
                    style={{
                        minHeight: '100vh',
                        display: 'flex',
                        flexDirection: 'column',
                        alignItems: 'center',
                        justifyContent: 'center',
                        gap: 12,
                        padding: 24,
                        textAlign: 'center',
                    }}
                >
                    <h2 style={{ margin: 0 }}>Something went wrong</h2>
                    <p style={{ margin: 0, maxWidth: 520, opacity: 0.8 }}>
                        {this.state.error.message || 'An unexpected rendering error occurred.'}
                    </p>
                    <button
                        type="button"
                        onClick={() => window.location.reload()}
                        style={{ padding: '6px 14px', cursor: 'pointer' }}
                    >
                        Reload
                    </button>
                </div>
            );
        }
        return this.props.children;
    }
}
