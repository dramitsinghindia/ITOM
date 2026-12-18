import React from 'react';
import { createRoot } from 'react-dom/client';
import { act } from 'react-dom/test-utils';
import App from './App';

test('renders ITOM navigation tabs without crashing', async () => {
  (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
  const container = document.createElement('div');
  document.body.appendChild(container);
  const root = createRoot(container);

  await act(async () => {
    root.render(<App />);
  });

  expect(container.textContent).toContain('ITOM');
  expect(container.textContent).toContain('Service Map');
  expect(container.textContent).toContain('Alerts');
  expect(container.textContent).toContain('Runbooks');
  expect(container.textContent).toContain('Operations');

  await act(async () => {
    root.unmount();
  });
  container.remove();
});
