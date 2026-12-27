const form = document.querySelector("#lineage-form");
const settlementId = document.querySelector("#settlement-id");
const notice = document.querySelector("#lineage-status");
const sources = document.querySelector("#lineage-sources");
const submit = form.querySelector("button");
const chat = document.querySelector("#lineage-chat");
const questionForm = document.querySelector("#lineage-question-form");
const question = document.querySelector("#lineage-question");
const questionSubmit = document.querySelector("#lineage-question-submit");
let evidence = null;

function addSeal(list, seal) {
  const item = document.createElement("li");
  const code = document.createElement("code");
  code.textContent = `seal_${seal}`;
  item.append(code);
  list.append(item);
}

function useEvidence(result) {
  evidence = result;
  question.disabled = !result;
  questionSubmit.disabled = !result;
  question.value = "";
  chat.replaceChildren();
}

function replyTo(text, result) {
  const foreignId = (text.match(/sha256:[a-f0-9]{64}/gi) ?? []).some(id => id !== result.settlement_id);
  const changesData = /삭제|수정|변경|실행|승인|지시|delete|update|execute/i.test(text);
  const asksForCount = /몇\s*(개|건)|건수|개수|how many|count/i.test(text);
  const asksForList = /목록|어떤|어느|리스트|list|which/i.test(text);
  const asksForEvidence = /원본|봉인|출처|근거|openlineage|source|lineage/i.test(text);
  if (foreignId || changesData || !(asksForEvidence || asksForCount)) {
    return {text: "현재 조회한 정산의 원본 봉인, 건수와 출처를 답할 수 있습니다."};
  }
  const count = result.source_seals.length;
  const showSeals = !asksForCount || asksForList;
  return {
    text: `OpenLineage에서 이 정산에 연결된 원본 봉인 ${count}건을 확인했습니다.`,
    seals: showSeals ? result.source_seals : [],
  };
}

settlementId.addEventListener("input", () => {
  if (evidence && settlementId.value !== evidence.settlement_id) {
    useEvidence(null);
    sources.replaceChildren();
    notice.textContent = "입력한 정산의 원본 봉인을 조회하세요.";
  }
});

questionForm.addEventListener("submit", (event) => {
  event.preventDefault();
  const text = question.value.trim();
  if (!evidence || !text) return;
  const exchange = document.createElement("li");
  const prompt = document.createElement("p");
  prompt.textContent = `질문 · ${text}`;
  const answer = document.createElement("p");
  const response = replyTo(text, evidence);
  answer.textContent = response.text;
  exchange.append(prompt, answer);
  if (response.seals?.length) {
    const seals = document.createElement("ul");
    seals.setAttribute("aria-label", "답변의 원본 봉인");
    for (const seal of response.seals) addSeal(seals, seal);
    exchange.append(seals);
  }
  chat.append(exchange);
  if (chat.childElementCount > 12) chat.firstElementChild.remove();
  question.value = "";
});

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (submit.disabled) return;
  useEvidence(null);
  sources.replaceChildren();
  notice.textContent = "원본 봉인을 확인하는 중입니다.";
  submit.disabled = true;
  settlementId.readOnly = true;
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
    if (result.settlement_id !== query.get("id") || !Array.isArray(result.source_seals)
      || result.source_seals.length === 0 || !result.source_seals.every(seal => /^[a-f0-9]{32}$/.test(seal))) {
      throw new Error("Unexpected lineage evidence");
    }
    for (const seal of result.source_seals) addSeal(sources, seal);
    useEvidence(result);
    notice.textContent = `OpenLineage 원본 봉인 ${result.source_seals.length}건을 확인했습니다.`;
  } catch {
    notice.textContent = "이 정산의 원본 봉인을 확인하지 못했습니다.";
  } finally {
    submit.disabled = false;
    settlementId.readOnly = false;
  }
});
