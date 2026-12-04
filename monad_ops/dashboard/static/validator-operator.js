// The API sends uint64 IDs and wei amounts as decimal strings.
function formatVotingWeight(value) {
    const unit = 10n ** 18n;
    const whole = (value / unit).toLocaleString("en-US");
    const fraction = (value % unit).toString().padStart(18, "0").replace(/0+$/, "");
    return fraction ? whole + "." + fraction : whole;
}

// The page supplies the configured ID before the first API response. Future
// responses can replace it or explicitly remove it. Only the ID survives an outage.
let lastValidatorId = document.body.dataset.validatorId || null;
function unavailableValidatorSet() {
    return {
        enabled: true, status: "unknown", error: "Validator set unavailable",
        operator: lastValidatorId === null ? null : { id: lastValidatorId },
    };
}

function renderValidatorOperator(container, snapshot) {
    const operator = snapshot.operator;
    const id = operator?.id;
    lastValidatorId = typeof id === "string" && /^\d+$/.test(id) ? id : null;
    container.replaceChildren();
    container.hidden = lastValidatorId === null;
    if (container.hidden) return;

    const blockKnown = Number.isSafeInteger(snapshot.finalized_block) && snapshot.finalized_block >= 0;
    const epochKnown = Number.isSafeInteger(snapshot.epoch) && snapshot.epoch >= 0;
    const pinned = snapshot.enabled && snapshot.status === "ok" && blockKnown && epochKnown;
    const wei = operator.weight_wei;
    const weight = pinned && typeof wei === "string" && /^\d+$/.test(wei) ? BigInt(wei) : null;
    const verified = weight !== null && (operator.active === true ||
        (operator.active === false && weight === 0n));
    let membership = "Membership unknown";
    if (verified) membership = operator.active ? "Active" : "Not active";

    const title = document.createElement("strong");
    title.textContent = `Validator #${id} · ${membership}`;
    const stake = document.createElement("div");
    const chain = document.body.dataset.chain || "";
    const unit = chain.toLowerCase() === "testnet" ? "test MON" : "MON";
    stake.textContent = verified ? `Voting weight ${formatVotingWeight(weight)} ${unit}` : "Voting weight unknown";
    const source = document.createElement("small");
    const epoch = epochKnown ? String(snapshot.epoch) : "unknown";
    const block = blockKnown ? snapshot.finalized_block.toLocaleString("en-US") : "unknown";
    const handover = snapshot.in_epoch_delay ? " · Handover" : "";
    source.textContent = `Epoch ${epoch} · Finalized block ${block}${handover}`;
    container.append(title, stake, source);
}
