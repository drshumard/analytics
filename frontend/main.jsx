import React from 'react';
import ReactDOM from 'react-dom/client';
import App from './App.jsx';

// WebKit can carry an input's keyboard focus style onto a dialog trigger
// when the user dismisses the dialog by clicking the backdrop.
const pointerFocus = () => document.documentElement.setAttribute("data-pointer-focus", "");
const clearPointerFocus = () => document.documentElement.removeAttribute("data-pointer-focus");
window.addEventListener("pointerdown", pointerFocus, true);
window.addEventListener("keydown", clearPointerFocus, true);
window.addEventListener("blur", clearPointerFocus);
if (import.meta.hot) {
  import.meta.hot.dispose(() => {
    window.removeEventListener("pointerdown", pointerFocus, true);
    window.removeEventListener("keydown", clearPointerFocus, true);
    window.removeEventListener("blur", clearPointerFocus);
    clearPointerFocus();
  });
}

ReactDOM.createRoot(document.getElementById('root')).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>
);
