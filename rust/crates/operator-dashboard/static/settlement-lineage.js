const form = document.querySelector("#lineage-form");
const settlementId = document.querySelector("#settlement-id");
const notice = document.querySelector("#lineage-status");
const sources = document.querySelector("#lineage-sources");
const evidenceResult = document.querySelector("#lineage-result");
const total = document.querySelector("#lineage-total");
const submit = form.querySelector("button");
const chat = document.querySelector("#lineage-chat");
const chatBody = chat.parentElement;
const empty = document.querySelector("#lineage-empty");
const questionForm = document.querySelector("#lineage-question-form");
const question = document.querySelector("#lineage-question");
const questionSubmit = document.querySelector("#lineage-question-submit");
const suggestions = document.querySelectorAll("[data-lineage-question]");
let evidence = null;
let lookupRequest = null;

function addSeal(list, seal) {
  const item = document.createElement("li");
  const code = document.createElement("code");
  code.textContent = `seal_${seal}`;
  item.append(code);
  list.append(item);
}

function useEvidence(result) {
  evidence = result;
  for (const button of suggestions) button.disabled = !result;
  question.disabled = !result;
  questionSubmit.disabled = !result;
  question.value = "";
  chat.replaceChildren();
  empty.hidden = false;
  empty.textContent = result
    ? "원본을 확인했습니다. 아래 추천 질문을 선택하거나 직접 질문을 입력하세요."
    : "정산 ID로 원본 봉인을 조회하면 대화를 시작할 수 있어요.";
  evidenceResult.hidden = !result;
  total.textContent = result ? `${result.source_seals.length}건` : "";
}

function showStatus(text, state) {
  notice.textContent = text;
  notice.dataset.state = state;
}

document.addEventListener("jammy:session-ended", () => {
  lookupRequest?.abort();
  useEvidence(null);
  settlementId.value = "";
  sources.replaceChildren();
  showStatus("", "idle");
});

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
    showStatus("입력한 정산의 원본 봉인을 조회하세요.", "idle");
  }
});

for (const button of suggestions) {
  button.addEventListener("click", () => {
    question.value = button.dataset.lineageQuestion;
    questionForm.requestSubmit();
  });
}

questionForm.addEventListener("submit", (event) => {
  event.preventDefault();
  const text = question.value.trim();
  if (!evidence || !text) return;
  const exchange = document.createElement("li");
  exchange.className = "lineage-exchange";
  const prompt = document.createElement("p");
  prompt.className = "lineage-prompt";
  prompt.textContent = text;
  const reply = document.createElement("div");
  reply.className = "lineage-reply";
  const author = document.createElement("strong");
  author.textContent = "정산 근거 도우미";
  const answer = document.createElement("p");
  const response = replyTo(text, evidence);
  answer.textContent = response.text;
  reply.append(author, answer);
  if (response.seals?.length) {
    const seals = document.createElement("ul");
    seals.setAttribute("aria-label", "답변의 원본 봉인");
    for (const seal of response.seals) addSeal(seals, seal);
    reply.append(seals);
  }
  exchange.append(prompt, reply);
  empty.hidden = true;
  chat.append(exchange);
  if (chat.childElementCount > 12) chat.firstElementChild.remove();
  chatBody.scrollTop = chatBody.scrollHeight;
  question.value = "";
});

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (submit.disabled) return;
  useEvidence(null);
  sources.replaceChildren();
  showStatus("원본 봉인을 확인하는 중입니다.", "loading");
  submit.disabled = true;
  settlementId.readOnly = true;
  const controller = new AbortController();
  lookupRequest = controller;
  try {
    const query = new URLSearchParams(new FormData(form));
    const response = await fetch(`/api/settlement-lineage?${query}`, {signal: controller.signal});
    if (response.status === 401) {
      window.location.assign("/settlement-lineage");
      return;
    }
    if (!response.ok) {
      throw new Error("Lineage unavailable");
    }
    const result = await response.json();
    if (controller.signal.aborted) return;
    if (result.settlement_id !== query.get("id") || !Array.isArray(result.source_seals)
      || result.source_seals.length === 0 || !result.source_seals.every(seal => /^[a-f0-9]{32}$/.test(seal))) {
      throw new Error("Unexpected lineage evidence");
    }
    for (const seal of result.source_seals) addSeal(sources, seal);
    useEvidence(result);
    showStatus("OpenLineage에서 원본을 확인했습니다.", "ready");
  } catch {
    if (!controller.signal.aborted) showStatus("이 정산의 원본 봉인을 확인하지 못했습니다.", "error");
  } finally {
    lookupRequest = null;
    submit.disabled = false;
    settlementId.readOnly = false;
  }
});
