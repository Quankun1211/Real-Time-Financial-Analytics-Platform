// hooks/useWebSocket.js
// Manages a WebSocket connection with automatic reconnect
import { useEffect, useRef, useState, useCallback } from 'react';
import { WS_URL } from '../utils/api';

export function useWebSocket() {
  const ws            = useRef(null);
  const retryTimer    = useRef(null);
  const [connected,  setConnected]  = useState(false);
  const [lastPayload, setLastPayload] = useState(null);

  const connect = useCallback(() => {
    try {
      ws.current = new WebSocket(WS_URL);

      ws.current.onopen = () => {
        setConnected(true);
        console.log('[WS] Connected');
      };

      ws.current.onmessage = (evt) => {
        try {
          setLastPayload(JSON.parse(evt.data));
        } catch { /* ignore malformed frames */ }
      };

      ws.current.onclose = () => {
        setConnected(false);
        console.log('[WS] Disconnected — reconnecting in 3s...');
        retryTimer.current = setTimeout(connect, 3000);
      };

      ws.current.onerror = (err) => {
        console.warn('[WS] Error', err);
        ws.current?.close();
      };
    } catch (err) {
      console.error('[WS] Failed to create socket', err);
      retryTimer.current = setTimeout(connect, 5000);
    }
  }, []);

  useEffect(() => {
    connect();
    return () => {
      clearTimeout(retryTimer.current);
      ws.current?.close();
    };
  }, [connect]);

  return { connected, lastPayload };
}
