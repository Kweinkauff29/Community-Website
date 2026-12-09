document.querySelectorAll('[data-screen]').forEach(button => {
    button.addEventListener('click', () => {
        for (const choice of document.querySelectorAll('[data-screen]')) {
            const selected = choice === button;
            choice.setAttribute('aria-pressed', String(selected));
            document.getElementById('screen-' + choice.dataset.screen).hidden = !selected;
        }
    });
});

const widgetCode = document.getElementById('widget-code');
if (widgetCode) {
    const status = document.getElementById('copy-result');
    widgetCode.addEventListener('change', () => {
        for (const code of document.querySelectorAll('.code-box pre')) {
            code.hidden = code.id !== 'code-' + widgetCode.value;
        }
        status.textContent = 'Your dashboard supplies the site key for your verified domain.';
    });
    document.getElementById('copy-code').addEventListener('click', async () => {
        const code = document.getElementById('code-' + widgetCode.value);
        try {
            await navigator.clipboard.writeText(code.textContent);
            status.textContent = 'Example copied.';
        } catch {
            const range = document.createRange();
            range.selectNodeContents(code);
            window.getSelection().removeAllRanges();
            window.getSelection().addRange(range);
            status.textContent = 'Example selected. Use your device’s copy command.';
        }
    });
}
