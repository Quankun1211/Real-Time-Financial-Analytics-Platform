// hooks/usePolling.js
// Polls a data-fetching function at a given interval.
import { useEffect, useState, useRef } from 'react';

/**
 * @param {Function} fetchFn   — async function returning data
 * @param {number}   interval  — poll interval in ms (default 5000)
 * @param {*}        initial   — initial state value
 */
export function usePolling(fetchFn, interval = 5000, initial = null) {
  const [data,    setData]    = useState(initial);
  const [loading, setLoading] = useState(true);
  const [error,   setError]   = useState(null);
  const timer = useRef(null);

  const load = async () => {
    try {
      const result = await fetchFn();
      setData(result);
      setError(null);
    } catch (err) {
      setError(err.message || 'Fetch error');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    load();                                   // immediate first fetch
    timer.current = setInterval(load, interval);
    return () => clearInterval(timer.current);
  }, [interval]); // eslint-disable-line react-hooks/exhaustive-deps

  return { data, loading, error, refresh: load };
}
