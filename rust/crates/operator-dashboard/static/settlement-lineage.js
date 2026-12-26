const form = document.querySelector("#lineage-form");
const notice = document.querySelector("#lineage-status");
const sources = document.querySelector("#lineage-sources");
const submit = form.querySelector("button");

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  sources.replaceChildren();
  notice.textContent = "원본 봉인을 확인하는 중입니다.";
  submit.disabled = true;
  try {
    const query = new URLSearchParams(new FormData(form));
    const response = await fetch(`/api/settlement-lineage?${query}`);
    if (response.status === 401) {
      window.location.assign("/settlement-lineage");
      return;
    }
    if (!response.ok) {
      throw new Error("Lineage unavailable");
    }
    const result = await response.json();
    for (const seal of result.source_seals) {
      const item = document.createElement("li");
      const code = document.createElement("code");
      code.textContent = `seal_${seal}`;
      item.append(code);
      sources.append(item);
    }
    notice.textContent = `OpenLineage 원본 봉인 ${result.source_seals.length}건을 확인했습니다.`;
  } catch {
    notice.textContent = "이 정산의 원본 봉인을 확인하지 못했습니다.";
  } finally {
    submit.disabled = false;
  }
});
