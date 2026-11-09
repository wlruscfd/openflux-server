<script lang="ts">
	import { browser } from '$app/environment';
	import {
		Plus,
		Search,
		QrCode,
		Pencil,
		Route,
		RotateCcw,
		Trash2,
		ToggleLeft,
		ToggleRight,
		AlertCircle
	} from 'lucide-svelte';
	import { t, i18n } from '$lib/i18n';
	import {
		api,
		ApiError,
		gbToBytes,
		keyStatus,
		bytesUsed,
		type KeyDTO,
		type KeyStatus,
		type NodeDTO,
		type CreateKeyResult,
		type RotateKeyResult
	} from '$lib/api';
	import { formatBytes, formatDate, shortId } from '$lib/format';
	import Card from '$lib/components/Card.svelte';
	import Button from '$lib/components/Button.svelte';
	import Badge from '$lib/components/Badge.svelte';
	import Modal from '$lib/components/Modal.svelte';
	import QRModal from '$lib/components/QRModal.svelte';
	import TokenReveal from '$lib/components/TokenReveal.svelte';
	import AvitoCookieHelp from '$lib/components/AvitoCookieHelp.svelte';
	import { toast } from '$lib/state/toast.svelte';
	import { confirmDialog } from '$lib/state/confirm.svelte';

	const PAGE_SIZE = 50;
	const STATUSES: KeyStatus[] = ['active', 'disabled', 'over_quota', 'expired'];

	const statusLabel: Record<KeyStatus, string> = {
		active: 'generic.statusActive',
		disabled: 'generic.statusDisabled',
		over_quota: 'generic.statusOverQuota',
		expired: 'generic.statusExpired'
	};
	const statusTone: Record<KeyStatus, 'ok' | 'muted' | 'danger' | 'warn'> = {
		active: 'ok',
		disabled: 'muted',
		over_quota: 'danger',
		expired: 'warn'
	};

	// create form
	let label = $state('');
	let docUrl = $state('');
	let docUrls = $state('');
	let avitoCookies = $state('');
	let transport = $state('yandex');
	let e2eEncryption = $state(false);
	let limitGb = $state('');
	let creating = $state(false);
	let createOpen = $state(false);
	const isMultistream = $derived(transport === 'yandex_multistream');
	const transportNeedsDocUrl = $derived(transport !== 'cupsonline' && transport !== 'avito');

	// result (fresh token / deeplink)
	let result = $state<CreateKeyResult | RotateKeyResult | null>(null);
	// The key the link in "result" belongs to. The exit node makes the rooms for cupsonline/avito
	// only after the key exists, so the link is rebuilt from the key once they are there.
	let resultKeyId = $state<string | null>(null);
	let qrOpen = $state(false);
	let createError = $state<string | null>(null);

	// list
	let keys = $state<KeyDTO[]>([]);
	let loading = $state(false);
	let search = $state('');
	let ownerFilter = $state('');
	let statusFilter = $state<'all' | KeyStatus>('all');
	let page = $state(0);
	let busyMap = $state<Record<string, boolean>>({});

	// limit modal
	let limitKey = $state<KeyDTO | null>(null);
	let limitInput = $state('');
	let limitBusy = $state(false);

	// cascade modal
	let nodes = $state<NodeDTO[]>([]);
	let cascadeKey = $state<KeyDTO | null>(null);
	let cascadeSelection = $state('');
	let cascadeBusy = $state(false);
	const cascadeTargets = $derived(
		nodes.filter((n) => n.PublicAddress && n.ID !== cascadeKey?.AssignedNodeID)
	);

	// edit modal
	let editKey = $state<KeyDTO | null>(null);
	let editLabel = $state('');
	let editTransport = $state('yandex');
	let editDocUrl = $state('');
	let editDocUrls = $state('');
	let editAvitoCookies = $state('');
	let editE2e = $state(false);
	let editLimitGb = $state('');
	let editEnabled = $state(true);
	let editBusy = $state(false);
	let editError = $state<string | null>(null);
	const editIsMultistream = $derived(editTransport === 'yandex_multistream');
	const editTransportNeedsDocUrl = $derived(editTransport !== 'cupsonline' && editTransport !== 'avito');

	let listError = $state<string | null>(null);

	const docLabel: Record<string, string> = {
		yandex: 'keys.docUrlYandex',
		volga: 'keys.docUrlYandex',
		yandex_multistream: 'keys.docUrlsYandex',
		boards: 'keys.docUrlBoards',
		mailru: 'keys.docUrlMailru',
		mts: 'keys.docUrlMts',
		telemost: 'keys.docUrlTelemost',
		cupsonline: 'keys.docUrlCups',
		avito: 'keys.docUrlAvito',
		bitrix: 'keys.docUrlBitrix',
		'bitrix-call': 'keys.docUrlBitrixCall',
		pruffme: 'keys.docUrlPruffme',
		direct: 'keys.docUrlDirect'
	};
	const docPlaceholder: Record<string, string> = {
		yandex: 'keys.docUrlPhYandex',
		volga: 'keys.docUrlPhYandex',
		yandex_multistream: 'keys.docUrlsPhYandex',
		boards: 'keys.docUrlPhBoards',
		mailru: 'keys.docUrlPhMailru',
		mts: 'keys.docUrlPhMts',
		telemost: 'keys.docUrlPhTelemost',
		cupsonline: 'keys.docUrlPhCups',
		avito: 'keys.docUrlPhAvito',
		bitrix: 'keys.docUrlPhBitrix',
		'bitrix-call': 'keys.docUrlPhBitrixCall',
		pruffme: 'keys.docUrlPhPruffme',
		direct: 'keys.docUrlPhDirect'
	};
	const docLabelFor = (tr: string) => t(docLabel[tr] ?? 'keys.docUrlGeneric');
	const docPlaceholderFor = (tr: string) => t(docPlaceholder[tr] ?? 'keys.docUrlPhGeneric');

	function errText(e: unknown): string {
		if (e instanceof ApiError) {
			if (e.message === 'network_error') return t('generic.error');
			if (e.message === 'unauthorized') return t('login.error');
			return e.message;
		}
		return t('generic.error');
	}

	async function loadKeys() {
		loading = true;
		try {
			keys = await api.listKeys({
				owner_ref: ownerFilter || undefined,
				limit: PAGE_SIZE,
				offset: page * PAGE_SIZE
			});
			listError = null;
		} catch (e) {
			keys = [];
			listError = errText(e);
		} finally {
			loading = false;
		}
	}

	async function loadNodes() {
		try {
			nodes = await api.listNodes();
		} catch {
			nodes = [];
		}
	}

	async function refreshAll() {
		await Promise.all([loadKeys(), loadNodes()]);
	}

	$effect(() => {
		if (!browser) return;
		loadKeys();
		loadNodes();
	});

	$effect(() => {
		ownerFilter;
		page;
		if (browser) loadKeys();
	});

	async function create() {
		if (creating) return;
		let parsedDocUrls: string[] = [];
		if (isMultistream) {
			parsedDocUrls = docUrls
				.split('\n')
				.map((s) => s.trim())
				.filter((s) => s);
			if (parsedDocUrls.length < 2) {
				createError = t('keys.invalidDocUrls');
				return;
			}
		} else if (transportNeedsDocUrl && !docUrl.trim()) {
			createError = t('keys.invalidDoc');
			return;
		}
		if (transport === 'avito' && !avitoCookies.trim()) {
			createError = t('keys.avitoCookiesRequired');
			return;
		}
		creating = true;
		createError = null;
		try {
			result = await api.createKey({
				label: label.trim() || undefined,
				doc_url: isMultistream || !docUrl.trim() ? undefined : docUrl.trim(),
				doc_urls: isMultistream ? parsedDocUrls : undefined,
				transport: transport || undefined,
				e2e_encryption: e2eEncryption,
				traffic_limit_bytes: gbToBytes(limitGb),
				avito_cookies: transport === 'avito' ? avitoCookies.trim() : undefined
			});
			resultKeyId = (result as CreateKeyResult).id;
			toast.ok(t('keys.createSuccess'));
			avitoCookies = '';
			label = '';
			docUrl = '';
			docUrls = '';
			limitGb = '';
			e2eEncryption = false;
			await loadKeys();
		} catch (e) {
			createError = errText(e);
		} finally {
			creating = false;
		}
	}

	function toggleEnabled(k: KeyDTO) {
		busyMap = { ...busyMap, [k.ID]: true };
		api
			.setKeyEnabled(k.ID, !k.Enabled)
			.then(async () => {
				await loadKeys();
			})
			.catch((e) => toast.error(errText(e)))
			.finally(() => {
				busyMap = { ...busyMap, [k.ID]: false };
			});
	}

	function openLimit(k: KeyDTO) {
		limitKey = k;
		limitInput = k.TrafficLimitBytes != null ? String(Math.round(k.TrafficLimitBytes / (1024 ** 3) * 10) / 10) : '';
	}

	function saveLimit() {
		if (!limitKey || limitBusy) return;
		limitBusy = true;
		const input = limitInput.trim();
		let bytes: number | null;
		if (input === '') {
			bytes = null;
		} else {
			const g = parseFloat(input);
			if (isNaN(g) || g <= 0) {
				toast.error(t('keys.limitGbShort'));
				limitBusy = false;
				return;
			}
			bytes = Math.round(g * 1024 ** 3);
		}
		api
			.patchKeyLimit(limitKey.ID, bytes)
			.then(async () => {
				toast.ok(t('keys.limitSaved'));
				limitKey = null;
				await loadKeys();
			})
			.catch((e) => toast.error(errText(e)))
			.finally(() => {
				limitBusy = false;
			});
	}

	function openCascade(k: KeyDTO) {
		cascadeKey = k;
		cascadeSelection = k.WarpProfileID ? 'warp' : (k.FinalExitNodeID ?? '');
	}

	function saveCascade() {
		if (!cascadeKey || cascadeBusy) return;
		cascadeBusy = true;
		const key = cascadeKey;
		const apply = async () => {
			if (cascadeSelection === 'warp') {
				if (key.FinalExitNodeID) await api.patchKeyFinalExit(key.ID, null);
				await api.patchKeyWarp(key.ID, true);
			} else if (cascadeSelection) {
				await api.patchKeyFinalExit(key.ID, cascadeSelection);
			} else {
				if (key.WarpProfileID) await api.patchKeyWarp(key.ID, false);
				if (key.FinalExitNodeID) await api.patchKeyFinalExit(key.ID, null);
			}
		};
		apply()
			.then(async () => {
				toast.ok(t('keys.cascadeUpdated'));
				cascadeKey = null;
				await loadKeys();
			})
			.catch((e) => {
				if (e instanceof ApiError && e.status === 502) {
					toast.error(t('keys.cascadeWarpFailed'));
				} else if (e instanceof ApiError && e.status === 409) {
					toast.error(t('keys.cascadeNoAddress'));
				} else {
					toast.error(errText(e));
				}
			})
			.finally(() => {
				cascadeBusy = false;
			});
	}

	function openEdit(k: KeyDTO) {
		editKey = k;
		editLabel = k.Label;
		editTransport = k.Transport;
		editDocUrl = k.DocURL;
		editDocUrls = (k.DocURLs ?? []).join('\n');
		editAvitoCookies = '';
		editE2e = k.E2EEncryption;
		editLimitGb =
			k.TrafficLimitBytes != null ? String(Math.round((k.TrafficLimitBytes / 1024 ** 3) * 10) / 10) : '';
		editEnabled = k.Enabled;
		editError = null;
	}

	async function saveEdit() {
		if (!editKey || editBusy) return;
		editBusy = true;
		editError = null;
		try {
			const body: Parameters<typeof api.patchKey>[1] = {
				label: editLabel.trim(),
				transport: editTransport,
				e2e_encryption: editE2e,
				enabled: editEnabled
			};
			const limit = editLimitGb.trim();
			if (limit === '') {
				if (editKey.TrafficLimitBytes != null) body.traffic_limit_bytes = null;
			} else {
				const g = parseFloat(limit);
				if (isNaN(g) || g <= 0) {
					editError = t('keys.limitGbShort');
					editBusy = false;
					return;
				}
				body.traffic_limit_bytes = Math.round(g * 1024 ** 3);
			}
			if (editIsMultistream) {
				const parsed = editDocUrls
					.split('\n')
					.map((s) => s.trim())
					.filter((s) => s);
				if (parsed.length < 2) {
					editError = t('keys.invalidDocUrls');
					editBusy = false;
					return;
				}
				body.doc_urls = parsed;
			} else if (editTransportNeedsDocUrl) {
				if (!editDocUrl.trim()) {
					editError = docLabelFor(editTransport);
					editBusy = false;
					return;
				}
				body.doc_url = editDocUrl.trim();
			}
			await api.patchKey(editKey.ID, body);
			if (editTransport === 'avito' && editAvitoCookies.trim()) {
				await api.setKeyCookies(editKey.ID, editAvitoCookies.trim());
				toast.ok(t('keys.avitoCookiesSaved'));
			}
			toast.ok(t('keys.editSaved'));
			editKey = null;
			await refreshAll();
		} catch (e) {
			editError = errText(e);
		} finally {
			editBusy = false;
		}
	}

	function confirmDelete(k: KeyDTO) {
		confirmDialog.ask({
			title: t('keys.deleteConfirmTitle'),
			message: k.Label ? `${t('keys.colLabel')}: ${k.Label}` : undefined,
			confirmLabel: t('keys.delete'),
			tone: 'danger',
			onConfirm: async () => {
				await api.deleteKey(k.ID);
				toast.ok(t('keys.deleted'));
				await loadKeys();
			}
		});
	}

	// The exit node makes the rooms for cupsonline/avito after the key exists, so the link that
	// comes back from create has no document in it yet. Rebuilding the link from the key the panel
	// re-reads puts the room list into the link the user copies or scans, instead of leaving the
	// app to resolve it later.
	function base64Url(text: string): string {
		const bytes = new TextEncoder().encode(text);
		let bin = '';
		for (const b of bytes) bin += String.fromCharCode(b);
		return btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
	}

	async function refreshDeepLink(): Promise<void> {
		if (!result || !resultKeyId) return;
		const token = result.token;
		try {
			const k = await api.getKey(resultKeyId);
			if (!k.DocURL && !k.DocURLs?.length) {
				toast.push(t('keys.refreshLinkHint'), 'info', 6000);
				return;
			}
			const payload: Record<string, unknown> = {
				name: k.Label,
				mode: 'key',
				control_url: location.origin,
				key_token: token,
				doc_url: k.DocURL ?? '',
				transport: k.Transport
			};
			if (k.DocURLs?.length) payload.doc_urls = k.DocURLs;
			if (k.E2EEncryption) payload.e2e_encryption = true;
			result = {
				...(result as CreateKeyResult),
				deep_link: 'openflux://import?data=' + base64Url(JSON.stringify(payload))
			};
		} catch (err) {
			toast.error(err instanceof ApiError ? err.message : String(err));
		}
	}

	function confirmRotate(k: KeyDTO) {
		confirmDialog.ask({
			title: t('keys.rotateConfirmTitle'),
			message: t('keys.rotateConfirmMsg'),
			confirmLabel: t('keys.rotate'),
			tone: 'accent',
			onConfirm: async () => {
				const res = await api.rotateKeyToken(k.ID);
				result = res;
				resultKeyId = k.ID;
				toast.ok(t('keys.rotated'));
				await loadKeys();
			}
		});
	}

	function resetFilters() {
		search = '';
		ownerFilter = '';
		statusFilter = 'all';
		page = 0;
	}

	const filtered = $derived.by(() => {
		let rows = keys;
		const q = search.trim().toLowerCase();
		if (q) rows = rows.filter((k) => k.Label.toLowerCase().includes(q) || k.ID.toLowerCase().includes(q));
		if (statusFilter !== 'all') rows = rows.filter((k) => keyStatus(k) === statusFilter);
		return rows;
	});
</script>

<svelte:head>
	<title>OpenFlux · {t('nav.keys')}</title>
</svelte:head>

<div class="space-y-6">
	<div class="flex items-center justify-between gap-3">
		<h1 class="text-2xl font-semibold tracking-tight text-[var(--of-ink)]">{t('keys.title')}</h1>
		<button type="button" class="of-iconbtn" title={t('generic.refresh')} disabled={loading} onclick={refreshAll}>
			<RotateCcw class="h-4 w-4" />
		</button>
	</div>

	{#if listError}
		<p class="flex items-center gap-1.5 rounded-xl border border-[var(--of-danger)] px-3 py-2 text-sm text-[var(--of-danger)]">
			<AlertCircle class="h-4 w-4" />
			{listError}
		</p>
	{/if}

	<!-- Create -->
	<Card title={t('keys.createTitle')}>
		{#snippet actions()}
			<Button size="sm" variant={createOpen ? 'secondary' : 'primary'} onclick={() => (createOpen = !createOpen)}>
				<Plus class="h-4 w-4" />
				{createOpen ? t('generic.cancel') : t('keys.create')}
			</Button>
		{/snippet}
		{#if createOpen}
		<form
			class="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4"
			onsubmit={(e) => {
				e.preventDefault();
				create();
			}}
		>
			<label class="block">
				<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{t('keys.label')}</span>
				<input class="input" bind:value={label} placeholder={t('keys.labelPh')} />
			</label>
			{#if isMultistream}
				<label class="block">
					<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{docLabelFor(transport)} *</span>
					<textarea class="input" rows="3" bind:value={docUrls} placeholder={t('keys.docUrlsPhYandex')}></textarea>
				</label>
			{:else if transportNeedsDocUrl}
				<label class="block">
					<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{docLabelFor(transport)} *</span>
					<input class="input" bind:value={docUrl} placeholder={docPlaceholderFor(transport)} />
				</label>
			{/if}
			<label class="block">
				<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{t('keys.transport')}</span>
				<select class="input" bind:value={transport}>
					<option value="yandex">yandex</option>
					<option value="yandex_multistream">yandex_multistream</option>
					<option value="boards">boards</option>
					<option value="mailru">mailru</option>
					<option value="mts">mts</option>
					<option value="telemost">telemost</option>
					<option value="cupsonline">cupsonline</option>
					<option value="avito">avito</option>
					<option value="bitrix">bitrix</option>
					<option value="bitrix-call">bitrix-call</option>
					<option value="pruffme">pruffme</option>
					<option value="direct">direct</option>
				</select>
			</label>
			<label class="block">
				<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{t('keys.limitGb')}</span>
				<input class="input" type="number" min="0" step="0.1" bind:value={limitGb} />
			</label>
			<label class="flex items-end gap-2 pb-2">
				<input type="checkbox" class="h-4 w-4" bind:checked={e2eEncryption} />
				<span class="text-xs font-medium text-[var(--of-muted)]">{t('keys.e2e')}</span>
			</label>
			{#if transport === 'avito'}
				<div class="space-y-2 sm:col-span-2 lg:col-span-4">
					<label class="block">
						<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{t('keys.avitoCookies')} *</span>
						<textarea class="input font-mono text-xs" rows="4" bind:value={avitoCookies} placeholder={t('keys.avitoCookiesPh')} autocomplete="off" spellcheck="false"></textarea>
					</label>
					<AvitoCookieHelp />
				</div>
			{/if}
			<div class="flex items-end sm:col-span-2 lg:col-span-4">
				<Button type="submit" variant="primary" disabled={creating} class="w-full">
					<Plus class="h-4 w-4" />
					{creating ? t('generic.loading') : t('keys.create')}
				</Button>
			</div>
		</form>
		{:else if !result}
			<p class="text-xs text-[var(--of-muted)]">{t('keys.createCollapsed')}</p>
		{/if}

		{#if createError}
			<p class="mt-3 flex items-center gap-1.5 text-sm text-[var(--of-danger)]">
				<AlertCircle class="h-4 w-4" />
				{createError}
			</p>
		{/if}

		{#if result && (result as RotateKeyResult & CreateKeyResult).deep_link}
			<div class="mt-4 space-y-3 rounded-xl border border-[var(--of-line)] bg-[var(--of-raise)] p-4">
				<div class="flex items-center justify-between gap-2">
					<h3 class="text-sm font-semibold text-[var(--of-ink)]">{t('keys.createdTitle')}</h3>
					<Button size="sm" variant="ghost" onclick={refreshDeepLink}>
						<RotateCcw class="h-4 w-4" />
						{t('keys.refreshLink')}
					</Button>
					<Button
						size="sm"
						variant="ghost"
						onclick={async () => {
							await refreshDeepLink();
							qrOpen = true;
						}}
					>
						<QrCode class="h-4 w-4" />
						{t('keys.qr')}
					</Button>
				</div>
				<TokenReveal label={t('keys.token')} value={(result as RotateKeyResult & CreateKeyResult).token} />
				<TokenReveal label={t('keys.connectLink')} value={(result as RotateKeyResult & CreateKeyResult).deep_link!} />
			</div>
		{/if}
	</Card>

	<!-- List -->
	<Card title={t('keys.listTitle')}>
		<div class="mb-4 grid grid-cols-1 gap-2 sm:grid-cols-[minmax(0,1fr)_minmax(0,1fr)_auto_auto]">
			<div class="relative">
				<Search class="pointer-events-none absolute top-1/2 left-3 h-4 w-4 -translate-y-1/2 text-[var(--of-muted)]" />
				<input class="input !pl-9" bind:value={search} placeholder={t('keys.searchPh')} />
			</div>
			<input class="input" bind:value={ownerFilter} placeholder={t('keys.filterOwnerPh')} />
			<select class="input" bind:value={statusFilter}>
				<option value="all">{t('keys.statusAll')}</option>
				{#each STATUSES as s (s)}
					<option value={s}>{t(statusLabel[s])}</option>
				{/each}
			</select>
			<Button size="sm" variant="ghost" onclick={resetFilters}>
				{t('keys.reset')}
			</Button>
		</div>

		<div class="overflow-x-auto">
			<table class="of-table of-stack">
				<thead>
					<tr>
						<th>{t('keys.colLabel')}</th>
						<th>{t('keys.colId')}</th>
						<th>{t('keys.colTransport')}</th>
						<th>{t('keys.colRoom')}</th>
						<th>{t('keys.colStatus')}</th>
						<th class="num">{t('keys.colTraffic')}</th>
						<th>{t('keys.colOwner')}</th>
						<th>{t('keys.colLastSeen')}</th>
						<th>{t('keys.colActions')}</th>
					</tr>
				</thead>
				<tbody>
					{#each filtered as k (k.ID)}
						{@const status = keyStatus(k)}
						<tr>
							<td class="of-title">
								<span class="font-medium text-[var(--of-ink)]">{k.Label || '—'}</span>
							</td>
							<td class="font-mono text-xs text-[var(--of-muted)]" title={k.ID} data-label={t('keys.colId')}>{shortId(k.ID)}</td>
							<td data-label={t('keys.colTransport')}>
								<span class="text-xs text-[var(--of-muted)]">{k.Transport}</span>
								{#if k.Transport === 'avito'}
									<Badge tone={k.HasCookies ? 'ok' : 'warn'}>{k.HasCookies ? t('keys.avitoCookiesSet') : t('keys.avitoCookiesMissing')}</Badge>
								{/if}
							</td>
							<td data-label={t('keys.colRoom')}>
							{#if k.Transport === 'cupsonline' || k.Transport === 'avito'}
								{#if k.RoomState === 'ready'}
									<Badge tone="ok" dot>{t('keys.roomReady')}</Badge>
								{:else if k.RoomState === 'failed'}
									<span title={k.RoomStateError ?? ''}>
										<Badge tone="danger" dot>{t('keys.roomFailed')}</Badge>
									</span>
								{:else}
									<Badge tone="warn" dot>{t('keys.roomWaiting')}</Badge>
								{/if}
							{:else}
								<span class="text-xs text-[var(--of-muted)]">-</span>
							{/if}
						</td>
						<td data-label={t('keys.colStatus')}>
								<Badge tone={statusTone[status]} dot>{t(statusLabel[status])}</Badge>
							</td>
							<td class="num tabular-nums text-[var(--of-ink)]" data-label={t('keys.colTraffic')}>
								<span class="whitespace-nowrap">
									{formatBytes(bytesUsed(k), i18n.lang)}
									{#if k.TrafficLimitBytes != null}
										<span class="text-[var(--of-muted)]"> / {formatBytes(k.TrafficLimitBytes, i18n.lang)}</span>
									{/if}
								</span>
							</td>
							<td class="text-xs text-[var(--of-muted)]" data-label={t('keys.colOwner')}>{k.OwnerRef || '—'}</td>
							<td class="text-xs whitespace-nowrap text-[var(--of-muted)]" data-label={t('keys.colLastSeen')}>{formatDate(k.LastSeenAt, i18n.lang)}</td>
							<td class="of-actions">
								<div class="flex flex-wrap items-center gap-1 sm:flex-nowrap">
									{#if k.Enabled}
										<button
											type="button"
											class="of-iconbtn"
											title={t('keys.disable')}
											disabled={busyMap[k.ID]}
											onclick={() => toggleEnabled(k)}
										>
											<ToggleLeft class="h-4 w-4" />
										</button>
									{:else}
										<button
											type="button"
											class="of-iconbtn"
											title={t('keys.enable')}
											disabled={busyMap[k.ID]}
											onclick={() => toggleEnabled(k)}
										>
											<ToggleRight class="h-4 w-4" />
										</button>
									{/if}
								<button type="button" class="of-iconbtn" title={t('keys.edit')} onclick={() => openEdit(k)}>
									<Pencil class="h-4 w-4" />
								</button>
									<button
										type="button"
										class="of-iconbtn {k.FinalExitNodeID || k.WarpProfileID ? '!text-[var(--of-accent)]' : ''}"
										title={t('keys.cascade')}
										onclick={() => openCascade(k)}
									>
										<Route class="h-4 w-4" />
									</button>
									<button
										type="button"
										class="of-iconbtn"
										title={t('keys.rotate')}
										onclick={() => confirmRotate(k)}
									>
										<RotateCcw class="h-4 w-4" />
									</button>
									<button type="button" class="of-iconbtn !text-[var(--of-danger)]" title={t('keys.delete')} onclick={() => confirmDelete(k)}>
										<Trash2 class="h-4 w-4" />
									</button>
								</div>
							</td>
						</tr>
					{:else}
						<tr>
							<td colspan="8" class="py-8 text-center text-[var(--of-muted)]">
								{keys.length === 0 ? t('keys.empty') : t('keys.emptyFiltered')}
							</td>
						</tr>
					{/each}
				</tbody>
			</table>
		</div>

		<div class="mt-4 flex items-center justify-between gap-3">
			<span class="text-xs text-[var(--of-muted)]">
				{loading ? t('generic.loading') : t('generic.showing', { from: String(page * PAGE_SIZE + 1), to: String(page * PAGE_SIZE + filtered.length), total: String(page * PAGE_SIZE + keys.length) })}
			</span>
			<div class="flex items-center gap-2">
				<Button size="sm" disabled={page === 0} onclick={() => (page = page - 1)}>
					{t('keys.prev')}
				</Button>
				<span class="text-xs text-[var(--of-muted)]">{t('keys.pages', { page: String(page + 1) })}</span>
				<Button size="sm" disabled={keys.length < PAGE_SIZE} onclick={() => (page = page + 1)}>
					{t('keys.next')}
				</Button>
			</div>
		</div>
	</Card>

	<!-- Edit modal -->
	<Modal open={!!editKey} title={t('keys.editTitle')} onClose={() => (editKey = null)}>
		<div class="space-y-3">
			<label class="block">
				<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{t('keys.label')}</span>
				<input class="input" bind:value={editLabel} placeholder={t('keys.labelPh')} />
			</label>
			<label class="block">
				<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{t('keys.transport')}</span>
				<select class="input" bind:value={editTransport}>
					<option value="yandex">yandex</option>
					<option value="yandex_multistream">yandex_multistream</option>
					<option value="boards">boards</option>
					<option value="mailru">mailru</option>
					<option value="mts">mts</option>
					<option value="telemost">telemost</option>
					<option value="cupsonline">cupsonline</option>
					<option value="avito">avito</option>
					<option value="bitrix">bitrix</option>
					<option value="bitrix-call">bitrix-call</option>
					<option value="pruffme">pruffme</option>
					<option value="direct">direct</option>
				</select>
			</label>
			{#if editIsMultistream}
				<label class="block">
					<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{docLabelFor(editTransport)} *</span>
					<textarea class="input" rows="3" bind:value={editDocUrls} placeholder={t('keys.docUrlsPhYandex')}></textarea>
				</label>
			{:else if editTransportNeedsDocUrl}
				<label class="block">
					<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{docLabelFor(editTransport)} *</span>
					<input class="input" bind:value={editDocUrl} placeholder={docPlaceholderFor(editTransport)} />
				</label>
			{/if}
			{#if editTransport === 'avito'}
				<label class="block">
					<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{t('keys.avitoCookiesReplace')}</span>
					<textarea class="input font-mono text-xs" rows="4" bind:value={editAvitoCookies} placeholder={t('keys.avitoCookiesPh')} autocomplete="off" spellcheck="false"></textarea>
				</label>
				<AvitoCookieHelp />
			{/if}
			<label class="block">
				<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{t('keys.limitGb')}</span>
				<input class="input" type="number" min="0" step="0.1" bind:value={editLimitGb} />
			</label>
			<label class="flex items-center gap-2">
				<input type="checkbox" class="h-4 w-4" bind:checked={editE2e} />
				<span class="text-xs font-medium text-[var(--of-muted)]">{t('keys.e2e')}</span>
			</label>
			<label class="flex items-center gap-2">
				<input type="checkbox" class="h-4 w-4" bind:checked={editEnabled} />
				<span class="text-xs font-medium text-[var(--of-muted)]">{t('keys.editEnabled')}</span>
			</label>
			<p class="text-xs text-[var(--of-muted)]">{t('keys.editRestartHint')}</p>
		</div>
		{#if editError}
			<p class="mt-3 flex items-center gap-1.5 text-sm text-[var(--of-danger)]">
				<AlertCircle class="h-4 w-4" />
				{editError}
			</p>
		{/if}
		{#snippet footer()}
			<Button size="sm" onclick={() => (editKey = null)} disabled={editBusy}>
				{t('generic.cancel')}
			</Button>
			<Button size="sm" variant="primary" onclick={saveEdit} disabled={editBusy}>
				{editBusy ? t('generic.loading') : t('generic.save')}
			</Button>
		{/snippet}
	</Modal>

	<!-- Limit modal -->
	<Modal
		open={!!limitKey}
		title={t('keys.setLimitTitle')}
		onClose={() => (limitKey = null)}
	>
		<label class="block">
			<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{t('keys.limitGbShort')}</span>
			<input class="input" type="number" min="0" step="0.1" bind:value={limitInput} placeholder={t('keys.setLimitPh')} />
		</label>
		{#snippet footer()}
			<Button size="sm" onclick={() => (limitKey = null)} disabled={limitBusy}>
				{t('generic.cancel')}
			</Button>
			<Button size="sm" variant="primary" onclick={saveLimit} disabled={limitBusy}>
				{limitBusy ? t('generic.loading') : t('generic.confirm')}
			</Button>
		{/snippet}
	</Modal>

	<!-- Cascade modal -->
	<Modal
		open={!!cascadeKey}
		title={t('keys.cascade')}
		onClose={() => (cascadeKey = null)}
	>
		<p class="mb-3 text-xs text-[var(--of-muted)]">{t('keys.cascadeHint')}</p>
		{#if cascadeSelection === 'warp'}
			<p class="mb-3 text-xs text-[var(--of-muted)]">{t('keys.cascadeWarpHint')}</p>
		{/if}
		<label class="block">
			<span class="mb-1.5 block text-xs font-medium text-[var(--of-muted)]">{t('keys.cascade')}</span>
			<select class="input" bind:value={cascadeSelection}>
				<option value="">{t('keys.cascadeDirect')}</option>
				<option value="warp">{t('keys.cascadeWarp')}</option>
				{#each cascadeTargets as n (n.ID)}
					<option value={n.ID}>{n.Name}</option>
				{/each}
			</select>
		</label>
		{#snippet footer()}
			<Button size="sm" onclick={() => (cascadeKey = null)} disabled={cascadeBusy}>
				{t('generic.cancel')}
			</Button>
			<Button size="sm" variant="primary" onclick={saveCascade} disabled={cascadeBusy}>
				{cascadeBusy ? t('generic.loading') : t('generic.confirm')}
			</Button>
		{/snippet}
	</Modal>

	<!-- QR for the last-created/rotated link -->
	<QRModal
		open={qrOpen}
		text={result && (result as RotateKeyResult & CreateKeyResult).deep_link ? (result as RotateKeyResult & CreateKeyResult).deep_link! : ''}
		title={t('keys.qrTitle')}
		hint={t('keys.qrHint')}
		onClose={() => (qrOpen = false)}
	/>
</div>