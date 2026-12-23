"use strict";

try {
  const saved = localStorage.getItem("jammy-portal-theme");
  if (saved === "light" || saved === "dark") document.documentElement.dataset.theme = saved;
} catch {
  document.documentElement.removeAttribute("data-theme");
}
