/**
 * Craft Blueprint JavaScript functionality
 * Handles financial calculations, price fetching, and UI interactions
 */

// Global configuration
const CRAFT_BP = {
    fuzzworkUrl: null, // Will be set from Django template
    productTypeId: null, // Will be set from Django template
};
const CRAFT_MANUAL_FINANCIAL_STATE = {
    itemsByRowKey: new Map(),
    excludedTypeIds: new Set(),
};
const CRAFT_FULL_UI_STATE = {
    restoreInProgress: false,
    restoreAttempted: false,
    autosaveInitialized: false,
    saveTimer: null,
};
const CRAFT_FULL_UI_STATE_VERSION = 1;
let CRAFT_COMPUTED_NEEDED_ROWS = null;
const CRAFT_BPC_CONTRACT_STATE = {
    loaded: false,
    loading: false,
    offersByBlueprintType: new Map(),
    selectedByBlueprintType: new Map(),
    fetchErrorsByBlueprintType: new Map(),
    coverageByBlueprintType: new Map(),
    coverageRows: [],
    coverageSignature: '',
    lastFetchAtMs: 0,
    cacheTtlSeconds: 1800,
    cachedAt: '',
    expiresAt: '',
    lastSynced: '',
    isCached: false,
    refreshFailed: false,
    lastFailureAt: '',
    refreshQueued: false,
    snapshotLoaded: false,
    droppedSelections: [],
    cacheTimerHandle: null,
};
const CRAFT_BPC_CONTRACT_REQUEST_TIMEOUT_MS = 180000;
const CRAFT_INDUSTRY_FEE_STATE = {
    loading: false,
    signature: '',
    loaded: false,
    totalJobCost: 0,
    totalApiCost: 0,
    jobs: [],
    errors: [],
    lastAttemptAtMs: 0,
};
const CRAFT_INDUSTRY_FEE_RETRY_MS = 15000;
const CRAFT_BUILD_SYSTEM_STATE = {
    loading: false,
    lastSignature: '',
    debounceTimer: null,
    structuresById: new Map(),
};
const CRAFT_LIVE_PAYLOAD_STATE = {
    loading: false,
    lastSignature: '',
    debounceTimer: null,
    requestSeq: 0,
    queued: false,
};
const CRAFT_BUILD_PLANNER_STATE = {
    rowsSignature: '',
    renderedSignature: '',
    slotAssignments: new Map(),
};
const CRAFT_BUILD_MAX_SLOTS = 10;
const CRAFT_SELECTION_SCOPE = {
    initialized: false,
    blueprintTypeId: 0,
    simulationId: null,
    draftId: '',
};

const CRAFT_BASKET_STATE = {
    products: [],
    initialized: false,
    searchDebounceTimer: null,
    isSearching: false,
};

const __ = (typeof window !== 'undefined' && typeof window.gettext === 'function') ? window.gettext.bind(window) : (msg => msg);

function craftBPIsDebugEnabled() {
    return (typeof window !== 'undefined' && window.INDY_HUB_DEBUG === true);
}

function craftBPDebugLog() {
    // Use console.log/info instead of console.debug so messages show up
    // in default Chrome/Firefox console filters.
    if (!craftBPIsDebugEnabled() || typeof console === 'undefined') {
        return;
    }

    if (typeof console.log === 'function') {
        console.log.apply(console, arguments);
        return;
    }
    if (typeof console.info === 'function') {
        console.info.apply(console, arguments);
    }
}

function updatePriceInputManualState(input, isManual) {
    if (!input) {
        return;
    }

    input.dataset.userModified = isManual ? 'true' : 'false';
    input.classList.toggle('is-manual', isManual);

    const cell = input.closest('td');
    if (cell) {
        cell.classList.toggle('has-manual', isManual);
    }

    const row = input.closest('tr');
    if (row) {
        const manualInRow = Array.from(row.querySelectorAll('.real-price, .sale-price-unit')).some(el => {
            if (el === input) {
                return isManual;
            }
            return el.dataset.userModified === 'true';
        });
        row.classList.toggle('has-manual', manualInRow);
        if (!manualInRow) {
            row.querySelectorAll('td.has-manual').forEach(td => td.classList.remove('has-manual'));
        }
    }
}

function escapeHtml(value) {
    if (value === null || value === undefined) {
        return '';
    }
    return String(value)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
}

function getBasketProducts() {
    if (!Array.isArray(CRAFT_BASKET_STATE.products) || CRAFT_BASKET_STATE.products.length === 0) {
        initDefaultBasketProducts();
    }
    return CRAFT_BASKET_STATE.products.map(p => {
        const bpId = Number(p.blueprint_type_id || p.type_id || 0);
        const bpName = String(p.blueprint_name || p.name || 'Blueprint');
        const prodName = String(p.product_name || bpName.replace(/\s+Blueprint$/i, '').replace(/\s+Reaction Formula$/i, ''));
        const prodId = p.product_type_id ? Number(p.product_type_id) : undefined;
        return {
            blueprint_type_id: bpId,
            blueprint_name: bpName,
            product_name: prodName,
            runs: Math.max(1, Number(p.runs) || 1),
            product_type_id: prodId,
            materials_tree: p.materials_tree,
            blueprint_icon_url: p.blueprint_icon_url || (bpId ? `https://images.evetech.net/types/${bpId}/bp?size=32` : undefined),
            product_icon_url: p.product_icon_url || (prodId ? `https://images.evetech.net/types/${prodId}/icon?size=32` : undefined),
            unit_cost: p.unit_cost,
            total_cost: p.total_cost,
            unit_revenue: p.unit_revenue,
            total_revenue: p.total_revenue,
            profit: p.profit,
            profit_margin: p.profit_margin,
            output_qty: p.output_qty,
        };
    });
}

function initDefaultBasketProducts() {
    const rawProducts = window.BLUEPRINT_DATA?.products;
    if (Array.isArray(rawProducts) && rawProducts.length > 0) {
        CRAFT_BASKET_STATE.products = rawProducts.map(p => {
            const bpId = Number(p.blueprint_type_id || p.type_id || 0);
            const bpName = String(p.blueprint_name || p.name || 'Blueprint');
            const prodName = String(p.product_name || bpName.replace(/\s+Blueprint$/i, '').replace(/\s+Reaction Formula$/i, ''));
            const prodId = p.product_type_id ? Number(p.product_type_id) : undefined;
            return {
                blueprint_type_id: bpId,
                blueprint_name: bpName,
                product_name: prodName,
                runs: Math.max(1, Number(p.runs) || 1),
                product_type_id: prodId,
                materials_tree: p.materials_tree,
                blueprint_icon_url: p.blueprint_icon_url || (bpId ? `https://images.evetech.net/types/${bpId}/bp?size=32` : undefined),
                product_icon_url: p.product_icon_url || (prodId ? `https://images.evetech.net/types/${prodId}/icon?size=32` : undefined),
                unit_cost: p.estimated_unit_cost ?? p.unit_cost,
                total_cost: p.estimated_cost ?? p.total_cost,
                unit_revenue: p.estimated_unit_revenue ?? p.unit_revenue,
                total_revenue: p.estimated_revenue ?? p.total_revenue,
                profit: p.estimated_profit ?? p.profit,
                profit_margin: p.profit_margin_pct ?? p.profit_margin,
                output_qty: p.final_product_qty ?? p.output_qty,
            };
        }).filter(p => p.blueprint_type_id > 0);
    } else {
        const rootBpId = Number(window.BLUEPRINT_DATA?.bp_type_id || window.BLUEPRINT_DATA?.type_id || 0);
        const rootRuns = Math.max(1, Number(document.getElementById('runsInput')?.value || window.BLUEPRINT_DATA?.num_runs || 1) || 1);
        const rootName = String(window.BLUEPRINT_DATA?.bp_name || window.BLUEPRINT_DATA?.name || 'Blueprint');
        const rootProductTypeId = window.BLUEPRINT_DATA?.product_type_id ? Number(window.BLUEPRINT_DATA.product_type_id) : undefined;
        const rootProductName = String(window.BLUEPRINT_DATA?.product_name || rootName.replace(/\s+Blueprint$/i, '').replace(/\s+Reaction Formula$/i, '')).trim();
        if (rootBpId > 0) {
            CRAFT_BASKET_STATE.products = [{
                blueprint_type_id: rootBpId,
                blueprint_name: rootName,
                product_name: rootProductName,
                runs: rootRuns,
                product_type_id: rootProductTypeId,
                materials_tree: window.BLUEPRINT_DATA?.materials_tree,
                blueprint_icon_url: `https://images.evetech.net/types/${rootBpId}/bp?size=32`,
                product_icon_url: rootProductTypeId ? `https://images.evetech.net/types/${rootProductTypeId}/icon?size=32` : undefined,
                output_qty: Math.max(1, Number(window.BLUEPRINT_DATA?.final_product_qty || rootRuns)),
            }];
        } else {
            CRAFT_BASKET_STATE.products = [];
        }
    }
}

function syncBasketFromPayloadProducts(products) {
    if (!Array.isArray(products) || products.length === 0) return;
    const currentMap = new Map(CRAFT_BASKET_STATE.products.map(p => [Number(p.blueprint_type_id), p]));
    CRAFT_BASKET_STATE.products = products.map(p => {
        const bpId = Number(p.blueprint_type_id || p.type_id);
        const existing = currentMap.get(bpId);
        const bpName = String(p.blueprint_name || existing?.blueprint_name || 'Blueprint');
        const prodName = String(p.product_name || existing?.product_name || bpName.replace(/\s+Blueprint$/i, '').replace(/\s+Reaction Formula$/i, ''));
        return {
            blueprint_type_id: bpId,
            blueprint_name: bpName,
            runs: Math.max(1, Number(p.runs || existing?.runs || 1)),
            product_type_id: p.product_type_id ? Number(p.product_type_id) : existing?.product_type_id,
            product_name: prodName,
            materials_tree: p.materials_tree || existing?.materials_tree,
            blueprint_icon_url: p.blueprint_icon_url || existing?.blueprint_icon_url || `https://images.evetech.net/types/${bpId}/bp?size=32`,
            product_icon_url: p.product_icon_url || existing?.product_icon_url || (p.product_type_id ? `https://images.evetech.net/types/${p.product_type_id}/icon?size=32` : undefined),
            unit_cost: p.estimated_unit_cost ?? p.unit_cost ?? existing?.unit_cost,
            total_cost: p.estimated_cost ?? p.total_cost ?? existing?.total_cost,
            unit_revenue: p.estimated_unit_revenue ?? p.unit_revenue ?? existing?.unit_revenue,
            total_revenue: p.estimated_revenue ?? p.total_revenue ?? existing?.total_revenue,
            profit: p.estimated_profit ?? p.profit ?? existing?.profit,
            profit_margin: p.profit_margin_pct ?? p.profit_margin ?? existing?.profit_margin,
            output_qty: p.final_product_qty ?? p.output_qty ?? existing?.output_qty,
        };
    });
    renderBasketItems();
}

function setBasketProducts(products, { triggerRefresh = true } = {}) {
    if (!Array.isArray(products) || products.length === 0) return;
    CRAFT_BASKET_STATE.products = products.map(p => {
        const bpId = Number(p.blueprint_type_id || p.type_id || 0);
        const bpName = String(p.blueprint_name || p.name || 'Blueprint');
        const prodName = String(p.product_name || bpName.replace(/\s+Blueprint$/i, '').replace(/\s+Reaction Formula$/i, ''));
        return {
            blueprint_type_id: bpId,
            blueprint_name: bpName,
            product_name: prodName,
            runs: Math.max(1, Number(p.runs) || 1),
            product_type_id: p.product_type_id ? Number(p.product_type_id) : undefined,
            blueprint_icon_url: p.blueprint_icon_url || (bpId ? `https://images.evetech.net/types/${bpId}/bp?size=32` : undefined),
            product_icon_url: p.product_icon_url || (p.product_type_id ? `https://images.evetech.net/types/${p.product_type_id}/icon?size=32` : undefined),
        };
    }).filter(p => p.blueprint_type_id > 0);

    renderBasketItems();
    if (triggerRefresh) {
        scheduleLiveCraftPayloadRefresh('change');
    }
}

function addBasketProduct(item) {
    if (!item) return;
    const bpId = Number(item.blueprint_type_id || item.type_id || 0);
    if (!bpId) return;

    if (!Array.isArray(CRAFT_BASKET_STATE.products)) {
        CRAFT_BASKET_STATE.products = [];
    }

    const bpName = String(item.blueprint_name || item.name || 'Blueprint');
    const prodName = String(item.product_name || bpName.replace(/\s+Blueprint$/i, '').replace(/\s+Reaction Formula$/i, ''));
    const existingIndex = CRAFT_BASKET_STATE.products.findIndex(p => Number(p.blueprint_type_id) === bpId);
    if (existingIndex >= 0) {
        CRAFT_BASKET_STATE.products[existingIndex].runs = Math.min(1000000, CRAFT_BASKET_STATE.products[existingIndex].runs + (Number(item.runs) || 1));
        if (item.product_type_id && !CRAFT_BASKET_STATE.products[existingIndex].product_type_id) {
            CRAFT_BASKET_STATE.products[existingIndex].product_type_id = Number(item.product_type_id);
        }
        if (prodName && (!CRAFT_BASKET_STATE.products[existingIndex].product_name || CRAFT_BASKET_STATE.products[existingIndex].product_name === 'Product')) {
            CRAFT_BASKET_STATE.products[existingIndex].product_name = prodName;
        }
    } else {
        CRAFT_BASKET_STATE.products.push({
            blueprint_type_id: bpId,
            blueprint_name: bpName,
            product_name: prodName,
            runs: Math.max(1, Number(item.runs) || 1),
            product_type_id: item.product_type_id ? Number(item.product_type_id) : undefined,
            blueprint_icon_url: item.blueprint_icon_url || `https://images.evetech.net/types/${bpId}/bp?size=32`,
            product_icon_url: item.product_icon_url || (item.product_type_id ? `https://images.evetech.net/types/${item.product_type_id}/icon?size=32` : undefined),
        });
    }

    renderBasketItems();
    scheduleLiveCraftPayloadRefresh('change');
}

function removeBasketProduct(index) {
    if (!Array.isArray(CRAFT_BASKET_STATE.products) || CRAFT_BASKET_STATE.products.length <= 1) {
        if (window.CraftBP?.pushStatus) {
            window.CraftBP.pushStatus(__('The basket must contain at least one product.'), 'warning');
        }
        return;
    }
    if (index >= 0 && index < CRAFT_BASKET_STATE.products.length) {
        CRAFT_BASKET_STATE.products.splice(index, 1);
        renderBasketItems();
        scheduleLiveCraftPayloadRefresh('change');
    }
}

function duplicateBasketProduct(index) {
    if (!Array.isArray(CRAFT_BASKET_STATE.products)) return;
    if (index >= 0 && index < CRAFT_BASKET_STATE.products.length) {
        const item = CRAFT_BASKET_STATE.products[index];
        CRAFT_BASKET_STATE.products.splice(index + 1, 0, { ...item });
        renderBasketItems();
        scheduleLiveCraftPayloadRefresh('change');
    }
}

function updateBasketProductRuns(index, runs) {
    if (!Array.isArray(CRAFT_BASKET_STATE.products)) return;
    if (index >= 0 && index < CRAFT_BASKET_STATE.products.length) {
        const cleanRuns = Math.max(1, Math.min(1000000, Math.floor(Number(runs) || 1)));
        if (CRAFT_BASKET_STATE.products[index].runs !== cleanRuns) {
            CRAFT_BASKET_STATE.products[index].runs = cleanRuns;
            renderBasketItems();
            scheduleLiveCraftPayloadRefresh('input');
        }
    }
}

function applyBasketBatchMultiplier(multiplier) {
    if (!Array.isArray(CRAFT_BASKET_STATE.products) || CRAFT_BASKET_STATE.products.length === 0) return;
    CRAFT_BASKET_STATE.products.forEach(p => {
        if (multiplier === 'reset') {
            p.runs = 1;
        } else {
            const mult = Number(multiplier) || 1;
            p.runs = Math.max(1, Math.min(1000000, Math.round(p.runs * mult)));
        }
    });
    renderBasketItems();
    scheduleLiveCraftPayloadRefresh('change');
}

function renderBasketItems() {
    const container = document.getElementById('basketItemsContainer');
    const countBadge = document.getElementById('basketCountBadge');
    const totalRunsBadge = document.getElementById('basketTotalRunsBadge');
    const products = getBasketProducts();

    const count = products.length;
    const totalRuns = products.reduce((acc, p) => acc + (Number(p.runs) || 1), 0);

    if (countBadge) {
        countBadge.textContent = `${count} ${count === 1 ? __('product') : __('products')}`;
    }
    if (totalRunsBadge) {
        totalRunsBadge.textContent = `${totalRuns} ${totalRuns === 1 ? __('run') : __('runs')}`;
    }

    const runsInput = document.getElementById('runsInput');
    if (runsInput && count === 1) {
        runsInput.value = products[0].runs;
    }

    if (!container) return;

    if (products.length === 0) {
        container.innerHTML = `<span class="text-muted small">${__('No products in basket. Search blueprints above to add.')}</span>`;
        return;
    }

    let html = '';
    products.forEach((prod, idx) => {
        const imgUrl = prod.product_icon_url || prod.blueprint_icon_url || `https://images.evetech.net/types/${prod.blueprint_type_id}/bp?size=32`;
        const name = escapeHtml(prod.blueprint_name || `Blueprint #${prod.blueprint_type_id}`);
        const runs = Number(prod.runs) || 1;

        html += `
            <div class="card bg-secondary-subtle border-secondary p-2 d-flex flex-row align-items-center gap-2 basket-item-card shadow-sm" data-index="${idx}" style="min-width: 260px;">
                <img src="${imgUrl}" class="rounded" style="width:32px;height:32px;object-fit:contain;" alt="${name}" onerror="if(!this.dataset.triedBp){this.dataset.triedBp='1';this.src='${prod.blueprint_icon_url || `https://images.evetech.net/types/${prod.blueprint_type_id}/bp?size=32`}';}">
                <div class="flex-grow-1 min-w-0">
                    <div class="fw-semibold text-truncate small" style="max-width: 140px;" title="${name}">${name}</div>
                    <div class="text-muted text-xs">ID: ${prod.blueprint_type_id}</div>
                </div>
                <div class="input-group input-group-sm" style="width: 105px;">
                    <button class="btn btn-outline-secondary px-2 basket-item-decrement" type="button" data-index="${idx}">-</button>
                    <input type="number" min="1" max="1000000" class="form-control form-control-sm text-center px-1 basket-item-runs-input" data-index="${idx}" value="${runs}">
                    <button class="btn btn-outline-secondary px-2 basket-item-increment" type="button" data-index="${idx}">+</button>
                </div>
                <button class="btn btn-sm btn-outline-secondary px-2 basket-item-duplicate" type="button" data-index="${idx}" title="${__('Duplicate')}"><i class="fas fa-copy"></i></button>
                <button class="btn btn-sm btn-outline-danger px-2 basket-item-remove" type="button" data-index="${idx}" title="${__('Remove')}" ${count <= 1 ? 'disabled' : ''}><i class="fas fa-times"></i></button>
            </div>
        `;
    });

    container.innerHTML = html;
}

function getLiveMaterialPricesMap() {
    const map = new Map();

    const estimates = window.BLUEPRINT_DATA?.price_estimates;
    if (estimates && typeof estimates === 'object') {
        Object.keys(estimates).forEach(tid => {
            const est = estimates[tid];
            const val = typeof est === 'object' ? Number(est.price || est.estimated_price || 0) : Number(est || 0);
            if (val > 0) map.set(Number(tid), val);
        });
    }

    if (window.SimulationAPI && typeof window.SimulationAPI.getState === 'function') {
        const state = window.SimulationAPI.getState();
        if (state && state.prices) {
            const pMap = mapLikeToMap(state.prices);
            pMap.forEach((p, tidStr) => {
                const tid = Number(tidStr);
                const val = (p && typeof p === 'object') ? Number(p.real ?? p.buy ?? p.fuzzwork ?? 0) : Number(p || 0);
                if (val > 0) map.set(tid, val);
            });
        }
    }

    const rows = document.querySelectorAll('#financialItemsBody tr[data-type-id]:not(.final-product-row)');
    rows.forEach(row => {
        const typeId = Number(row.getAttribute('data-type-id'));
        if (!typeId) return;
        const costInput = row.querySelector('.real-price, .cost-price-unit');
        if (costInput) {
            const val = getCraftPriceInputValue(costInput);
            if (val > 0) {
                map.set(typeId, val);
                return;
            }
        }
        const fuzzInput = row.querySelector('.fuzzwork-price');
        if (fuzzInput) {
            const val = getCraftPriceInputValue(fuzzInput);
            if (val > 0 && !map.has(typeId)) {
                map.set(typeId, val);
            }
        }
    });

    return map;
}

function getLiveUnitPriceForMaterial(typeId, pricesMap = null) {
    if (!typeId) return 0;
    if (pricesMap && typeof pricesMap.get === 'function') {
        const cached = pricesMap.get(typeId);
        if (cached !== undefined) return cached;
    }
    const map = getLiveMaterialPricesMap();
    return map.get(typeId) || 0;
}

function calculateTreeLeafCostClient(nodes, pricesMap = null) {
    if (!Array.isArray(nodes) || nodes.length === 0) return 0;
    const prices = pricesMap || getLiveMaterialPricesMap();
    let total = 0;
    nodes.forEach(node => {
        const typeId = Number(node.type_id || node.typeId || 0);
        const sub = node.sub_materials;
        let isBuy = false;
        if (window.SimulationAPI && typeof window.SimulationAPI.getItemState === 'function') {
            const state = window.SimulationAPI.getItemState(typeId);
            if (state && state.mode === 'buy') isBuy = true;
        }
        if (sub && Array.isArray(sub) && sub.length > 0 && !isBuy) {
            total += calculateTreeLeafCostClient(sub, prices);
        } else {
            const qty = Number(node.quantity || node.qty || 0);
            const unitPrice = prices.get(typeId) || 0;
            total += qty * unitPrice;
        }
    });
    return total;
}

function renderPerProductBreakdown() {
    const tableBody = document.getElementById('perProductFinancialBody');
    const countBadge = document.getElementById('perProductCountBadge');
    if (!tableBody) return;

    const products = getBasketProducts();
    if (countBadge) {
        countBadge.textContent = `${products.length} ${products.length === 1 ? __('product') : __('products')}`;
    }

    if (!products.length) {
        tableBody.innerHTML = `<tr><td colspan="8" class="text-center text-muted py-3">${__('No products configured.')}</td></tr>`;
        return;
    }

    const materialPricesMap = getLiveMaterialPricesMap();

    const salePricesMap = new Map();
    document.querySelectorAll('#financialItemsBody .sale-price-unit[data-type-id]').forEach(input => {
        const tid = Number(input.getAttribute('data-type-id'));
        if (tid > 0) {
            salePricesMap.set(tid, getCraftPriceInputValue(input));
        }
    });

    let rowsHtml = '';
    products.forEach((prod) => {
        const name = escapeHtml(prod.product_name || prod.blueprint_name || `Blueprint #${prod.blueprint_type_id}`);
        const imgUrl = prod.product_icon_url || prod.blueprint_icon_url || `https://images.evetech.net/types/${prod.blueprint_type_id}/bp?size=32`;
        const runs = Number(prod.runs) || 1;
        const outputQty = Number(prod.output_qty || prod.final_product_qty) || runs;

        let treeToCalc = prod.materials_tree;
        if ((!treeToCalc || treeToCalc.length === 0) && products.length === 1) {
            treeToCalc = window.BLUEPRINT_DATA?.materials_tree;
        }

        let totalCost = 0;
        if (Array.isArray(treeToCalc) && treeToCalc.length > 0) {
            totalCost = calculateTreeLeafCostClient(treeToCalc, materialPricesMap);
        }
        if (totalCost <= 0) {
            totalCost = Number(prod.total_cost) || Number(prod.estimated_cost) || 0;
        }
        const unitCost = outputQty > 0 && totalCost > 0 ? (totalCost / outputQty) : (Number(prod.unit_cost) || Number(prod.estimated_unit_cost) || 0);

        let saleUnitPrice = 0;
        const prodTypeId = Number(prod.product_type_id || prod.type_id || 0);
        if (prodTypeId > 0) {
            if (salePricesMap.has(prodTypeId) && salePricesMap.get(prodTypeId) > 0) {
                saleUnitPrice = salePricesMap.get(prodTypeId);
            }
            if (saleUnitPrice <= 0 && window.SimulationAPI && typeof window.SimulationAPI.getPrice === 'function') {
                const p = window.SimulationAPI.getPrice(prodTypeId, 'sale');
                if (p && typeof p.value === 'number') saleUnitPrice = p.value;
                if (saleUnitPrice <= 0) {
                    const f = window.SimulationAPI.getPrice(prodTypeId, 'fuzzwork');
                    if (f && typeof f.value === 'number') saleUnitPrice = f.value;
                }
            }
            if (saleUnitPrice <= 0) {
                const fuzzInput = document.querySelector(`.fuzzwork-price[data-type-id="${prodTypeId}"]`);
                if (fuzzInput) {
                    saleUnitPrice = getCraftPriceInputValue(fuzzInput);
                }
            }
            if (saleUnitPrice <= 0) {
                const estimates = window.BLUEPRINT_DATA?.price_estimates;
                if (estimates && estimates[prodTypeId]) {
                    const est = estimates[prodTypeId];
                    const val = typeof est === 'object' ? Number(est.price || est.estimated_price || 0) : Number(est || 0);
                    if (val > 0) saleUnitPrice = val;
                }
            }
        }

        const totalRev = saleUnitPrice > 0 ? (outputQty * saleUnitPrice) : (Number(prod.total_revenue) || Number(prod.estimated_revenue) || 0);
        const profit = totalRev - totalCost;
        const margin = totalRev > 0 ? ((profit / totalRev) * 100) : (prod.profit_margin !== undefined ? Number(prod.profit_margin) : 0);
        const marginClass = margin >= 0 ? 'text-success' : 'text-danger';

        rowsHtml += `
            <tr>
                <td>
                    <div class="d-flex align-items-center gap-2">
                        <img src="${imgUrl}" class="rounded" style="width:24px;height:24px;" alt="${name}">
                        <span class="fw-semibold text-truncate small" style="max-width: 200px;">${name}</span>
                    </div>
                </td>
                <td class="text-end small">${formatInteger(runs)}</td>
                <td class="text-end small">${formatInteger(outputQty)}</td>
                <td class="text-end small text-muted">${unitCost > 0 ? (formatCraftPriceInputValue(unitCost) + ' ISK') : '—'}</td>
                <td class="text-end small ${totalCost > 0 ? 'text-danger' : 'text-muted'}">${totalCost > 0 ? (formatCraftPriceInputValue(totalCost) + ' ISK') : '—'}</td>
                <td class="text-end small ${totalRev > 0 ? 'text-success' : 'text-muted'}">${totalRev > 0 ? (formatCraftPriceInputValue(totalRev) + ' ISK') : '—'}</td>
                <td class="text-end small fw-bold ${profit >= 0 ? 'text-success' : 'text-danger'}">${(profit >= 0 ? '+' : '') + formatCraftPriceInputValue(profit)} ISK</td>
                <td class="text-end small fw-semibold ${marginClass}">${margin.toFixed(1)}%</td>
            </tr>
        `;
    });

    tableBody.innerHTML = rowsHtml;
}

function syncBasketVisibilityWithActiveTab(tabName = null) {
    const activeTab = tabName || (typeof getActiveCraftMainTabName === 'function' ? getActiveCraftMainTabName() : 'plan');
    const basketCard = document.getElementById('productBasketCard');
    if (basketCard) {
        if (activeTab === 'plan') {
            basketCard.classList.remove('d-none');
        } else {
            basketCard.classList.add('d-none');
        }
    }
}

function initBasketToolbar() {
    if (CRAFT_BASKET_STATE.initialized) {
        renderBasketItems();
        syncBasketVisibilityWithActiveTab();
        return;
    }
    CRAFT_BASKET_STATE.initialized = true;
    initDefaultBasketProducts();
    renderBasketItems();
    renderPerProductBreakdown();
    syncBasketVisibilityWithActiveTab();

    const searchInput = document.getElementById('basketSearchInput');
    const searchResults = document.getElementById('basketSearchResults');
    const clearSearchBtn = document.getElementById('basketClearSearchBtn');

    if (searchInput) {
        searchInput.addEventListener('input', (e) => {
            const query = String(e.target.value || '').trim();
            if (clearSearchBtn) {
                clearSearchBtn.classList.toggle('d-none', !query);
            }
            if (CRAFT_BASKET_STATE.searchDebounceTimer) {
                clearTimeout(CRAFT_BASKET_STATE.searchDebounceTimer);
            }
            if (query.length < 2) {
                if (searchResults) {
                    searchResults.style.display = 'none';
                    searchResults.innerHTML = '';
                }
                return;
            }
            CRAFT_BASKET_STATE.searchDebounceTimer = setTimeout(async () => {
                const searchUrl = new URL(window.BLUEPRINT_DATA?.urls?.search_blueprints || '/indy_hub/api/search-blueprints/', window.location.origin);
                searchUrl.searchParams.set('q', query);
                try {
                    const res = await fetch(searchUrl.toString(), {
                        headers: { 'Accept': 'application/json' },
                        credentials: 'same-origin',
                    });
                    if (!res.ok) return;
                    const data = await res.json();
                    if (!searchResults) return;
                    const items = Array.isArray(data.results) ? data.results : [];
                    if (items.length === 0) {
                        searchResults.innerHTML = `<div class="dropdown-item text-muted small">${__('No matching craftable blueprints found')}</div>`;
                    } else {
                        searchResults.innerHTML = items.map(item => `
                            <a href="#" class="dropdown-item d-flex align-items-center gap-2 py-2 basket-search-result-item" data-bp-id="${item.blueprint_type_id}" data-bp-name="${escapeHtml(item.blueprint_name)}" data-prod-id="${item.product_type_id || ''}" data-prod-name="${escapeHtml(item.product_name || '')}" data-bp-icon="${item.blueprint_icon_url || ''}" data-prod-icon="${item.product_icon_url || ''}">
                                <img src="${item.product_icon_url || item.blueprint_icon_url}" class="rounded" style="width:24px;height:24px;" alt="">
                                <div class="flex-grow-1 text-truncate">
                                    <div class="fw-semibold small text-truncate">${escapeHtml(item.blueprint_name)}</div>
                                </div>
                                <span class="badge bg-secondary-subtle text-secondary-emphasis text-xs">+ ${__('Add')}</span>
                            </a>
                        `).join('');
                    }
                    searchResults.style.display = 'block';
                } catch (err) {
                    console.error('[CraftBP] Search blueprints failed', err);
                }
            }, 200);
        });

        if (clearSearchBtn) {
            clearSearchBtn.addEventListener('click', () => {
                searchInput.value = '';
                clearSearchBtn.classList.add('d-none');
                if (searchResults) {
                    searchResults.style.display = 'none';
                    searchResults.innerHTML = '';
                }
            });
        }
    }

    if (searchResults) {
        searchResults.addEventListener('click', (e) => {
            const itemEl = e.target.closest('.basket-search-result-item');
            if (itemEl) {
                e.preventDefault();
                const bpId = Number(itemEl.dataset.bpId);
                const bpName = itemEl.dataset.bpName;
                const prodId = Number(itemEl.dataset.prodId) || undefined;
                const prodName = itemEl.dataset.prodName || bpName.replace(/\s+Blueprint$/i, '').replace(/\s+Reaction Formula$/i, '');
                const bpIcon = itemEl.dataset.bpIcon;
                const prodIcon = itemEl.dataset.prodIcon;
                addBasketProduct({
                    blueprint_type_id: bpId,
                    blueprint_name: bpName,
                    product_name: prodName,
                    runs: 1,
                    product_type_id: prodId,
                    blueprint_icon_url: bpIcon,
                    product_icon_url: prodIcon,
                });
                if (searchInput) searchInput.value = '';
                if (clearSearchBtn) clearSearchBtn.classList.add('d-none');
                searchResults.style.display = 'none';
            }
        });

        document.addEventListener('click', (e) => {
            if (!searchResults.contains(e.target) && e.target !== searchInput) {
                searchResults.style.display = 'none';
            }
        });
    }

    // Basket item container delegated events
    const basketContainer = document.getElementById('basketItemsContainer');
    if (basketContainer) {
        basketContainer.addEventListener('click', (e) => {
            const decBtn = e.target.closest('.basket-item-decrement');
            if (decBtn) {
                const idx = Number(decBtn.dataset.index);
                const prod = CRAFT_BASKET_STATE.products[idx];
                if (prod) {
                    updateBasketProductRuns(idx, Math.max(1, prod.runs - 1));
                }
                return;
            }
            const incBtn = e.target.closest('.basket-item-increment');
            if (incBtn) {
                const idx = Number(incBtn.dataset.index);
                const prod = CRAFT_BASKET_STATE.products[idx];
                if (prod) {
                    updateBasketProductRuns(idx, Math.min(1000000, prod.runs + 1));
                }
                return;
            }
            const dupBtn = e.target.closest('.basket-item-duplicate');
            if (dupBtn) {
                const idx = Number(dupBtn.dataset.index);
                duplicateBasketProduct(idx);
                return;
            }
            const remBtn = e.target.closest('.basket-item-remove');
            if (remBtn) {
                const idx = Number(remBtn.dataset.index);
                removeBasketProduct(idx);
                return;
            }
        });

        basketContainer.addEventListener('change', (e) => {
            const runsInput = e.target.closest('.basket-item-runs-input');
            if (runsInput) {
                const idx = Number(runsInput.dataset.index);
                updateBasketProductRuns(idx, runsInput.value);
            }
        });
    }

    // Batch multiplier buttons
    document.querySelectorAll('.basket-multiplier-btn').forEach(btn => {
        btn.addEventListener('click', () => {
            const mult = btn.dataset.multiplier;
            applyBasketBatchMultiplier(mult);
        });
    });
}

function formatInteger(value) {
    const num = Number(value) || 0;
    return num.toLocaleString();
}

function parseCraftPriceInputValue(value) {
    if (typeof value === 'number') {
        return Number.isFinite(value) ? value : 0;
    }

    let cleaned = String(value ?? '').trim();
    if (!cleaned) {
        return 0;
    }

    cleaned = cleaned
        .replace(/,/g, '')
        .replace(/[^\d.\-]/g, '');

    if (!cleaned || cleaned === '-' || cleaned === '.' || cleaned === '-.') {
        return 0;
    }

    const firstDotIndex = cleaned.indexOf('.');
    if (firstDotIndex !== -1) {
        cleaned = `${cleaned.slice(0, firstDotIndex + 1)}${cleaned.slice(firstDotIndex + 1).replace(/\./g, '')}`;
    }

    const number = Number.parseFloat(cleaned);
    return Number.isFinite(number) ? number : 0;
}

function formatCraftPriceInputValue(value) {
    const numericValue = Number(value);
    const safeValue = Number.isFinite(numericValue) ? numericValue : 0;
    return safeValue.toLocaleString('en-US', {
        minimumFractionDigits: 2,
        maximumFractionDigits: 2,
    });
}

function getCraftPriceInputValue(input) {
    if (!input) {
        return 0;
    }
    return parseCraftPriceInputValue(input.value);
}

function setCraftPriceInputValue(input, value, { preserveEditing = false } = {}) {
    if (!input) {
        return;
    }

    const numericValue = parseCraftPriceInputValue(value);
    input.dataset.numericValue = String(numericValue);

    if (preserveEditing && document.activeElement === input && !input.readOnly) {
        input.value = numericValue.toFixed(2);
        return;
    }

    input.value = formatCraftPriceInputValue(numericValue);
}

function bindCraftPriceInputFormatting(input) {
    if (!input || input.dataset.priceFormattingBound === 'true') {
        return;
    }

    input.type = 'text';
    input.setAttribute('inputmode', 'decimal');
    input.setAttribute('autocomplete', 'off');

    input.addEventListener('focus', () => {
        if (input.readOnly) {
            return;
        }
        const numericValue = getCraftPriceInputValue(input);
        input.value = numericValue.toFixed(2);
    });

    input.addEventListener('blur', () => {
        setCraftPriceInputValue(input, getCraftPriceInputValue(input));
    });

    input.dataset.priceFormattingBound = 'true';
    setCraftPriceInputValue(input, getCraftPriceInputValue(input));
}

if (typeof window !== 'undefined') {
    window.parseCraftPriceInputValue = parseCraftPriceInputValue;
    window.formatCraftPriceInputValue = formatCraftPriceInputValue;
    window.getCraftPriceInputValue = getCraftPriceInputValue;
    window.setCraftPriceInputValue = setCraftPriceInputValue;
    window.bindCraftPriceInputFormatting = bindCraftPriceInputFormatting;
}

function formatDateTimeShort(value) {
    const numeric = Number(value);
    const parsed = (Number.isFinite(numeric) && numeric > 0)
        ? numeric
        : Date.parse(String(value || '').trim());
    if (!Number.isFinite(parsed) || parsed <= 0) {
        return __('Unknown');
    }
    try {
        return new Date(parsed).toLocaleString();
    } catch (error) {
        return __('Unknown');
    }
}

function mapLikeToMap(source) {
    if (!source) {
        return new Map();
    }
    if (source instanceof Map) {
        return source;
    }
    if (Array.isArray(source)) {
        return new Map(source);
    }
    if (typeof source.entries === 'function') {
        try {
            return new Map(source.entries());
        } catch (error) {
            // Fall back to Object.entries below
        }
    }
    return new Map(Object.entries(source));
}

function getProductTypeIdValue() {
    const fromConfig = Number(CRAFT_BP.productTypeId);
    if (Number.isFinite(fromConfig) && fromConfig > 0) {
        return fromConfig;
    }
    const fromBlueprint = Number(window.BLUEPRINT_DATA?.product_type_id || window.BLUEPRINT_DATA?.productTypeId || 0);
    return Number.isFinite(fromBlueprint) ? fromBlueprint : 0;
}

function getSimulationPricesMap() {
    if (!window.SimulationAPI || typeof window.SimulationAPI.getState !== 'function') {
        return new Map();
    }
    const state = window.SimulationAPI.getState();
    if (!state || !state.prices) {
        return new Map();
    }
    return mapLikeToMap(state.prices);
}

function getCurrentQueryParam(name) {
    try {
        const params = new URLSearchParams(window.location.search || '');
        return String(params.get(name) || '').trim();
    } catch (error) {
        return '';
    }
}

function sanitizeScopeToken(rawValue) {
    return String(rawValue || '').trim().replace(/[^A-Za-z0-9_-]/g, '').slice(0, 64);
}

function createDraftScopeToken() {
    return `${Date.now().toString(36)}${Math.random().toString(36).slice(2, 10)}`;
}

function ensureCraftSelectionScope() {
    if (CRAFT_SELECTION_SCOPE.initialized) {
        return CRAFT_SELECTION_SCOPE;
    }

    const blueprintTypeId = Number(getCurrentBlueprintTypeId()) || 0;
    const simRaw = getCurrentQueryParam('sim');
    const simNumeric = Number(simRaw);
    if (Number.isFinite(simNumeric) && simNumeric > 0) {
        CRAFT_SELECTION_SCOPE.initialized = true;
        CRAFT_SELECTION_SCOPE.blueprintTypeId = blueprintTypeId;
        CRAFT_SELECTION_SCOPE.simulationId = Math.floor(simNumeric);
        CRAFT_SELECTION_SCOPE.draftId = '';
        return CRAFT_SELECTION_SCOPE;
    }

    let draftId = sanitizeScopeToken(getCurrentQueryParam('draft'));
    if (!draftId) {
        draftId = createDraftScopeToken();
        try {
            const nextUrl = new URL(window.location.href);
            nextUrl.searchParams.set('draft', draftId);
            window.history.replaceState(window.history.state, '', nextUrl.toString());
        } catch (error) {
            // Ignore URL sync failures and continue with in-memory draft scope.
        }
    }

    CRAFT_SELECTION_SCOPE.initialized = true;
    CRAFT_SELECTION_SCOPE.blueprintTypeId = blueprintTypeId;
    CRAFT_SELECTION_SCOPE.simulationId = null;
    CRAFT_SELECTION_SCOPE.draftId = draftId;
    return CRAFT_SELECTION_SCOPE;
}

function resetCraftSelectionScope() {
    CRAFT_SELECTION_SCOPE.initialized = false;
}

function getCraftSelectionScopeSuffix() {
    const scope = ensureCraftSelectionScope();
    if (scope.simulationId) {
        return `sim_${scope.simulationId}`;
    }
    const draftId = sanitizeScopeToken(scope.draftId) || 'default';
    return `draft_${draftId}`;
}

function getScopedCraftStorageKey(prefix) {
    const scope = ensureCraftSelectionScope();
    return `${prefix}_${String(scope.blueprintTypeId || 0)}_${getCraftSelectionScopeSuffix()}`;
}

function setCraftSimulationScope(simulationId) {
    const numericSimulationId = Number(simulationId) || 0;
    if (numericSimulationId <= 0) {
        return;
    }
    try {
        const nextUrl = new URL(window.location.href);
        nextUrl.searchParams.set('sim', String(Math.floor(numericSimulationId)));
        nextUrl.searchParams.delete('draft');
        nextUrl.searchParams.delete('buy');
        window.history.replaceState(window.history.state, '', nextUrl.toString());
    } catch (error) {
        console.error('[CraftBP] Failed updating simulation scope URL', error);
    }
    resetCraftSelectionScope();
    ensureCraftSelectionScope();
    CRAFT_FULL_UI_STATE.restoreAttempted = false;
}

function getBpcContractStorageKey() {
    return getScopedCraftStorageKey('craft_bp_bpc_contracts');
}

function getBuyCraftStorageKey() {
    return getScopedCraftStorageKey('craft_bp_buy_craft');
}

function getBuildPlannerSlotsStorageKey() {
    return getScopedCraftStorageKey('craft_bp_build_slots');
}

function getCraftFullUiStateStorageKey() {
    return getScopedCraftStorageKey('craft_bp_full_ui_state');
}

function getCraftMainTabStorageKey() {
    return getScopedCraftStorageKey('craft_bp_main_tab');
}

function saveBuyCraftStateToStorage() {
    const storageKey = getBuyCraftStorageKey();
    const buyTypeIds = getCurrentBuyCraftDecisions();
    try {
        localStorage.setItem(storageKey, JSON.stringify({ buy: buyTypeIds }));
    } catch (error) {
        console.error('[CraftBP] Failed to persist buy/craft state', error);
    }
}

function loadBuyCraftStateFromStorage() {
    const storageKey = getBuyCraftStorageKey();
    try {
        const raw = localStorage.getItem(storageKey);
        if (!raw) {
            return [];
        }
        const parsed = JSON.parse(raw);
        const source = Array.isArray(parsed) ? parsed : parsed?.buy;
        if (!Array.isArray(source)) {
            return [];
        }
        return Array.from(
            new Set(
                source
                    .map((value) => Number(String(value).trim()) || 0)
                    .filter((value) => value > 0)
            )
        );
    } catch (error) {
        console.error('[CraftBP] Failed to load buy/craft state', error);
        return [];
    }
}

function applyBuyCraftStateToTree(buyTypeIds) {
    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        return;
    }

    const buySet = new Set(
        (Array.isArray(buyTypeIds) ? buyTypeIds : [])
            .map((value) => Number(String(value).trim()) || 0)
            .filter((value) => value > 0)
    );

    treeTab.querySelectorAll('input.mat-switch[data-type-id]').forEach((switchEl) => {
        if (switchEl.dataset.fixedMode === 'useless' || switchEl.dataset.userState === 'useless') {
            return;
        }
        const typeId = Number(switchEl.getAttribute('data-type-id')) || 0;
        if (!typeId) {
            return;
        }
        const mode = buySet.has(typeId) ? 'buy' : 'prod';
        switchEl.dataset.userState = mode;
        switchEl.checked = mode !== 'buy';
        updateSwitchLabel(switchEl);
    });

    if (typeof window.refreshTreeSwitchHierarchy === 'function') {
        window.refreshTreeSwitchHierarchy();
    }
    if (window.SimulationAPI && typeof window.SimulationAPI.refreshFromDom === 'function') {
        window.SimulationAPI.refreshFromDom();
    }
    refreshTabsAfterStateChange();
}

function loadSelectedBpcContractsFromStorage() {
    const storageKey = getBpcContractStorageKey();
    CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType = new Map();

    try {
        const raw = localStorage.getItem(storageKey);
        if (!raw) {
            return;
        }
        const parsed = JSON.parse(raw);
        if (!parsed || typeof parsed !== 'object') {
            return;
        }

        Object.entries(parsed).forEach(([bpTypeIdRaw, offersRaw]) => {
            const blueprintTypeId = Number(bpTypeIdRaw) || 0;
            if (!blueprintTypeId || !Array.isArray(offersRaw)) {
                return;
            }
            const offerMap = new Map();
            offersRaw.forEach((offerRaw) => {
                const contractId = Number(offerRaw && offerRaw.contract_id) || 0;
                if (!contractId) {
                    return;
                }
                const normalized = {
                    blueprint_type_id: blueprintTypeId,
                    contract_id: contractId,
                    title: String(offerRaw.title || '').trim(),
                    price_total: Number(offerRaw.price_total) || 0,
                    price_per_run: Number(offerRaw.price_per_run) || 0,
                    runs: Math.max(1, Number(offerRaw.runs) || 1),
                    copies: Math.max(1, Number(offerRaw.copies) || 1),
                    me: Number(offerRaw.me) || 0,
                    te: Number(offerRaw.te) || 0,
                    issued_at: String(offerRaw.issued_at || ''),
                    expires_at: String(offerRaw.expires_at || ''),
                    selected_at: Number(offerRaw.selected_at) || Date.now(),
                };
                offerMap.set(contractId, normalized);
            });
            if (offerMap.size > 0) {
                CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.set(blueprintTypeId, offerMap);
            }
        });
    } catch (error) {
        console.error('[CraftBP] Failed to load selected BPC contracts from storage', error);
    }
}

function saveSelectedBpcContractsToStorage() {
    const storageKey = getBpcContractStorageKey();
    const payload = {};
    CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.forEach((offerMap, blueprintTypeId) => {
        if (!(offerMap instanceof Map) || offerMap.size === 0) {
            return;
        }
        payload[String(blueprintTypeId)] = Array.from(offerMap.values());
    });
    try {
        localStorage.setItem(storageKey, JSON.stringify(payload));
    } catch (error) {
        console.error('[CraftBP] Failed to persist selected BPC contracts', error);
    }
}

function getSelectedContractOffersForBlueprint(blueprintTypeId) {
    const numericBlueprintTypeId = Number(blueprintTypeId) || 0;
    if (!numericBlueprintTypeId) {
        return [];
    }
    const offerMap = CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.get(numericBlueprintTypeId);
    if (!(offerMap instanceof Map) || offerMap.size === 0) {
        return [];
    }
    return Array.from(offerMap.values()).sort((left, right) => (Number(left.selected_at) || 0) - (Number(right.selected_at) || 0));
}

function getSelectedContractRunsForBlueprint(blueprintTypeId) {
    return getSelectedContractOffersForBlueprint(blueprintTypeId).reduce((total, offer) => {
        return total + Math.max(0, Number(offer.runs) || 0);
    }, 0);
}

function upsertSelectedContractOffer(blueprintTypeId, offer) {
    const numericBlueprintTypeId = Number(blueprintTypeId) || 0;
    const contractId = Number(offer && offer.contract_id) || 0;
    if (!numericBlueprintTypeId || !contractId) {
        return false;
    }
    let offerMap = CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.get(numericBlueprintTypeId);
    if (!(offerMap instanceof Map)) {
        offerMap = new Map();
        CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.set(numericBlueprintTypeId, offerMap);
    }
    const existingOffer = offerMap.get(contractId) || null;
    const selectedAtCandidate = Number(offer?.selected_at) || 0;
    offerMap.set(contractId, {
        blueprint_type_id: numericBlueprintTypeId,
        contract_id: contractId,
        title: String(offer.title || '').trim(),
        price_total: Number(offer.price_total) || 0,
        price_per_run: Number(offer.price_per_run) || 0,
        runs: Math.max(1, Number(offer.runs) || 1),
        copies: Math.max(1, Number(offer.copies) || 1),
        me: Number(offer.me) || 0,
        te: Number(offer.te) || 0,
        issued_at: String(offer.issued_at || ''),
        expires_at: String(offer.expires_at || ''),
        selected_at: selectedAtCandidate || Number(existingOffer?.selected_at) || Date.now(),
    });
    return true;
}

function removeSelectedContractOffer(blueprintTypeId, contractId) {
    const numericBlueprintTypeId = Number(blueprintTypeId) || 0;
    const numericContractId = Number(contractId) || 0;
    if (!numericBlueprintTypeId || !numericContractId) {
        return false;
    }
    const offerMap = CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.get(numericBlueprintTypeId);
    if (!(offerMap instanceof Map)) {
        return false;
    }
    const removed = offerMap.delete(numericContractId);
    if (offerMap.size === 0) {
        CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.delete(numericBlueprintTypeId);
    }
    return removed;
}

function getPlannedBlueprintTypeIdsForContracts() {
    const plannedTypeIds = new Set();
    getBlueprintConfigsForFinancialPlanner().forEach((bp) => {
        const blueprintTypeId = Number(bp?.type_id || bp?.typeId) || 0;
        const productTypeId = Number(bp?.product_type_id || bp?.productTypeId || blueprintTypeId) || 0;
        if (!blueprintTypeId || !productTypeId) {
            return;
        }
        if (!isProductPlannedForProduction(productTypeId)) {
            return;
        }
        plannedTypeIds.add(blueprintTypeId);
    });
    return plannedTypeIds;
}

function getKnownOfferForBlueprintContract(blueprintTypeId, contractId) {
    const numericBlueprintTypeId = Number(blueprintTypeId) || 0;
    const numericContractId = Number(contractId) || 0;
    if (!numericBlueprintTypeId || !numericContractId) {
        return null;
    }

    const liveOffers = CRAFT_BPC_CONTRACT_STATE.offersByBlueprintType.get(numericBlueprintTypeId) || [];
    const liveOffer = Array.isArray(liveOffers)
        ? liveOffers.find((offer) => Number(offer?.contract_id) === numericContractId)
        : null;
    if (liveOffer) {
        return {
            ...liveOffer,
            blueprint_type_id: numericBlueprintTypeId,
            contract_id: numericContractId,
        };
    }

    if (CRAFT_BPC_CONTRACT_STATE.offersByBlueprintType.has(numericBlueprintTypeId)
        && !CRAFT_BPC_CONTRACT_STATE.fetchErrorsByBlueprintType.has(numericBlueprintTypeId)) {
        return null;
    }
    const selectedOfferMap = CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.get(numericBlueprintTypeId);
    if (selectedOfferMap instanceof Map && selectedOfferMap.has(numericContractId)) {
        const selectedOffer = selectedOfferMap.get(numericContractId);
        if (isBpcOfferExpired(selectedOffer)) {
            return null;
        }
        return {
            ...selectedOffer,
            blueprint_type_id: numericBlueprintTypeId,
            contract_id: numericContractId,
        };
    }
    return null;
}

function getRelatedOffersForContract(contractId, sourceBlueprintTypeId = 0, sourceOffer = null) {
    const numericContractId = Number(contractId) || 0;
    const numericSourceTypeId = Number(sourceBlueprintTypeId) || 0;
    if (!numericContractId) {
        return [];
    }

    const candidateBlueprintTypeIds = getPlannedBlueprintTypeIdsForContracts();
    CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.forEach((_offerMap, blueprintTypeIdRaw) => {
        const blueprintTypeId = Number(blueprintTypeIdRaw) || 0;
        if (blueprintTypeId > 0) {
            candidateBlueprintTypeIds.add(blueprintTypeId);
        }
    });
    CRAFT_BPC_CONTRACT_STATE.offersByBlueprintType.forEach((_offers, blueprintTypeIdRaw) => {
        const blueprintTypeId = Number(blueprintTypeIdRaw) || 0;
        if (blueprintTypeId > 0) {
            candidateBlueprintTypeIds.add(blueprintTypeId);
        }
    });
    if (numericSourceTypeId > 0) {
        candidateBlueprintTypeIds.add(numericSourceTypeId);
    }

    const related = [];
    candidateBlueprintTypeIds.forEach((blueprintTypeId) => {
        const offer = getKnownOfferForBlueprintContract(blueprintTypeId, numericContractId);
        if (!offer) {
            return;
        }
        related.push({
            ...offer,
            blueprint_type_id: blueprintTypeId,
            contract_id: numericContractId,
        });
    });

    if (numericSourceTypeId > 0) {
        const sourceRuns = Math.max(1, Number(sourceOffer?.runs) || 1);
        const sourcePresent = related.some(
            (offer) => Number(offer?.blueprint_type_id) === numericSourceTypeId
        );
        if (!sourcePresent && Number(sourceRuns) > 0) {
            related.push({
                blueprint_type_id: numericSourceTypeId,
                contract_id: numericContractId,
                title: String(sourceOffer?.title || '').trim(),
                price_total: Number(sourceOffer?.price_total) || 0,
                price_per_run: Number(sourceOffer?.price_per_run) || 0,
                runs: sourceRuns,
                copies: Math.max(1, Number(sourceOffer?.copies) || 1),
                me: Number(sourceOffer?.me) || 0,
                te: Number(sourceOffer?.te) || 0,
                issued_at: String(sourceOffer?.issued_at || ''),
                expires_at: String(sourceOffer?.expires_at || ''),
            });
        }
    }

    return related;
}

function selectContractPackFromOffer(blueprintTypeId, offer) {
    const numericBlueprintTypeId = Number(blueprintTypeId) || 0;
    const contractId = Number(offer?.contract_id) || 0;
    if (!numericBlueprintTypeId || !contractId) {
        return [];
    }

    const relatedOffers = getRelatedOffersForContract(contractId, numericBlueprintTypeId, offer);
    const affectedBlueprintTypeIds = new Set();
    relatedOffers.forEach((relatedOffer) => {
        const relatedTypeId = Number(relatedOffer?.blueprint_type_id) || 0;
        if (!relatedTypeId) {
            return;
        }
        if (upsertSelectedContractOffer(relatedTypeId, relatedOffer)) {
            affectedBlueprintTypeIds.add(relatedTypeId);
        }
    });
    return Array.from(affectedBlueprintTypeIds);
}

function removeSelectedContractPack(contractId) {
    const numericContractId = Number(contractId) || 0;
    if (!numericContractId) {
        return [];
    }

    const affectedBlueprintTypeIds = [];
    Array.from(CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.keys()).forEach((blueprintTypeIdRaw) => {
        const blueprintTypeId = Number(blueprintTypeIdRaw) || 0;
        if (!blueprintTypeId) {
            return;
        }
        if (removeSelectedContractOffer(blueprintTypeId, numericContractId)) {
            affectedBlueprintTypeIds.push(blueprintTypeId);
        }
    });
    return affectedBlueprintTypeIds;
}

function getSelectedContractsCoverageSignature() {
    const tokens = [];
    CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.forEach((offerMap, blueprintTypeIdRaw) => {
        const blueprintTypeId = Number(blueprintTypeIdRaw) || 0;
        if (!blueprintTypeId || !(offerMap instanceof Map) || offerMap.size === 0) {
            return;
        }
        const offerTokens = Array.from(offerMap.values())
            .map((offer) => {
                const contractId = Number(offer?.contract_id) || 0;
                const runs = Math.max(1, Number(offer?.runs) || 1);
                return `${contractId}:${runs}`;
            })
            .sort();
        tokens.push(`${blueprintTypeId}[${offerTokens.join(',')}]`);
    });
    tokens.sort();
    return tokens.join('|');
}

function computeBpcCoverageSignature() {
    const runsInputEl = document.getElementById('runsInput');
    const runs = runsInputEl ? (Number(runsInputEl.value) || 0) : (Number(window.BLUEPRINT_DATA?.num_runs) || 0);

    const blueprintUseTokens = [];
    document.querySelectorAll('#configure-pane input.bp-use-input[data-blueprint-type-id]').forEach((input) => {
        const blueprintTypeId = Number(input.getAttribute('data-blueprint-type-id')) || 0;
        if (!blueprintTypeId) {
            return;
        }
        const selected = !input.disabled && Boolean(input.checked);
        blueprintUseTokens.push(`${blueprintTypeId}:${selected ? 1 : 0}`);
    });
    blueprintUseTokens.sort();

    const modeTokens = [];
    getBlueprintConfigsForFinancialPlanner().forEach((bp) => {
        const productTypeId = Number(bp?.product_type_id || bp?.productTypeId || 0) || 0;
        if (!productTypeId) {
            return;
        }
        modeTokens.push(`${productTypeId}:${getTreeSwitchModeForType(productTypeId)}`);
    });
    modeTokens.sort();

    // Owned components reduce the number of runs that actually need building, so
    // the owned list is part of this cache key.
    const ownedAllocation = getOwnedAllocation();
    const ownedSignature = ownedAllocation ? String(ownedAllocation.signature || '') : '';

    return [
        `runs=${runs}`,
        `use=${blueprintUseTokens.join(',')}`,
        `mode=${modeTokens.join(',')}`,
        `contracts=${getSelectedContractsCoverageSignature()}`,
        `owned=${ownedSignature}`,
    ].join('|');
}

/**
 * Runs actually required per product type, net of owned components.
 * SimulationAPI derives these from the same allocation the planner uses, so a
 * component covered by stock stops asking for BPC runs.
 */
function getRequiredRunsByProductTypeId() {
    const map = new Map();
    const api = window.SimulationAPI;
    if (!api || typeof api.getProductionCycles !== 'function') {
        return map;
    }
    (api.getProductionCycles() || []).forEach((entry) => {
        const productTypeId = Number(entry?.typeId ?? entry?.type_id) || 0;
        if (!productTypeId) {
            return;
        }
        map.set(productTypeId, Math.max(0, Number(entry?.cycles) || 0));
    });
    return map;
}

function rebuildCanonicalBpcCoverageState({ force = false } = {}) {
    const nextSignature = computeBpcCoverageSignature();
    if (!force && CRAFT_BPC_CONTRACT_STATE.coverageSignature === nextSignature) {
        return {
            rows: CRAFT_BPC_CONTRACT_STATE.coverageRows,
            byBlueprintType: CRAFT_BPC_CONTRACT_STATE.coverageByBlueprintType,
        };
    }

    const blueprintConfigs = getBlueprintConfigsForFinancialPlanner();
    if (!Array.isArray(blueprintConfigs) || blueprintConfigs.length === 0) {
        CRAFT_BPC_CONTRACT_STATE.coverageRows = [];
        CRAFT_BPC_CONTRACT_STATE.coverageByBlueprintType = new Map();
        CRAFT_BPC_CONTRACT_STATE.coverageSignature = nextSignature;
        return { rows: [], byBlueprintType: CRAFT_BPC_CONTRACT_STATE.coverageByBlueprintType };
    }

    const cyclesSummary = getCraftCyclesSummaryForFinancialPlanner();
    const liveRequiredRuns = getRequiredRunsByProductTypeId();
    const bpcAllocation = getOwnedAllocation();
    const grossProdCraftables = bpcAllocation && bpcAllocation.grossProdCraftables instanceof Map
        ? bpcAllocation.grossProdCraftables
        : new Map();
    const mainBpInfo = getMainBlueprintInfoForFinancialPlanner();
    const blueprintNames = getBlueprintNameMapFromConfigPane();
    const selectedByBlueprintType = getBlueprintUseSelectionFromDom();
    const runsInputEl = document.getElementById('runsInput');

    const mainBpTypeId = Number(
        mainBpInfo.type_id
        || mainBpInfo.typeId
        || (window.BLUEPRINT_DATA && (window.BLUEPRINT_DATA.bp_type_id || window.BLUEPRINT_DATA.type_id))
        || 0
    ) || 0;
    const mainNumRuns = runsInputEl
        ? (Number(runsInputEl.value) || 0)
        : (Number(window.BLUEPRINT_DATA?.num_runs) || 0);
    const mainAvailableRuns = (mainBpInfo && Boolean(mainBpInfo.is_copy) && mainBpInfo.runs_available != null)
        ? (Number(mainBpInfo.runs_available) || 0)
        : null;

    const rows = [];
    const byBlueprintType = new Map();

    const basketProducts = typeof getBasketProducts === 'function' ? getBasketProducts() : [];

    blueprintConfigs.forEach((bp) => {
        const blueprintTypeId = Number(bp?.type_id || bp?.typeId) || 0;
        if (!blueprintTypeId) {
            return;
        }

        const productTypeId = Number(bp?.product_type_id || bp?.productTypeId || blueprintTypeId) || 0;
        if (!isProductPlannedForProduction(productTypeId)) {
            return;
        }

        const cyclesData = cyclesSummary[productTypeId]
            || cyclesSummary[String(productTypeId)]
            || cyclesSummary[blueprintTypeId]
            || cyclesSummary[String(blueprintTypeId)];

        // Live cycles are net of owned components. A component that appears in
        // the tree but produced no cycles this pass is fully covered by stock,
        // so it needs zero BPC runs. Anything the simulation cannot resolve
        // (notably the final product itself) falls back to the server summary.
        let requiredRuns = null;
        const basketMatch = basketProducts.find(p => Number(p.blueprint_type_id || p.type_id) === blueprintTypeId || (p.product_type_id && Number(p.product_type_id) === productTypeId));
        if (basketMatch) {
            requiredRuns = Math.max(1, Number(basketMatch.runs) || 1);
        } else if (liveRequiredRuns.has(productTypeId)) {
            requiredRuns = liveRequiredRuns.get(productTypeId);
        } else if (grossProdCraftables.has(productTypeId)) {
            requiredRuns = 0;
        } else if (cyclesData) {
            requiredRuns = Number(cyclesData.cycles) || 0;
        } else if (mainBpTypeId && blueprintTypeId === mainBpTypeId) {
            requiredRuns = mainNumRuns;
        }
        if (requiredRuns === null) {
            return;
        }
        requiredRuns = Math.max(0, Number(requiredRuns) || 0);
        if (requiredRuns <= 0) {
            return;
        }

        const userOwns = Boolean(
            bp?.user_owns
            ?? bp?.userOwns
            ?? bp?.is_owned
            ?? bp?.isOwned
        );
        const isCopy = Boolean(bp?.is_copy ?? bp?.isCopy);
        const runsAvailableRaw = bp?.runs_available ?? bp?.runsAvailable;
        const hasRunsAvailable = runsAvailableRaw !== null && runsAvailableRaw !== undefined && runsAvailableRaw !== '';
        const hasOriginal = userOwns && !isCopy;
        const selectedInConfigure = Boolean(selectedByBlueprintType.get(blueprintTypeId));

        let ownedRunsSelected = 0;
        if (selectedInConfigure) {
            if (hasOriginal) {
                ownedRunsSelected = Number.POSITIVE_INFINITY;
            } else if (userOwns && isCopy && hasRunsAvailable) {
                ownedRunsSelected = Number(runsAvailableRaw) || 0;
            }
        }
        if (mainBpTypeId && blueprintTypeId === mainBpTypeId && mainAvailableRuns !== null && selectedInConfigure) {
            ownedRunsSelected = mainAvailableRuns;
        }

        const selectedContracts = getSelectedContractOffersForBlueprint(blueprintTypeId);
        const contractRunsSelected = selectedContracts.reduce((total, offer) => {
            return total + Math.max(1, Number(offer?.runs) || 1);
        }, 0);
        const selectedContractIds = selectedContracts
            .map((offer) => Number(offer?.contract_id) || 0)
            .filter((id) => id > 0);

        const effectiveAvailableRuns = Number.isFinite(ownedRunsSelected)
            ? Math.max(0, ownedRunsSelected + contractRunsSelected)
            : Number.POSITIVE_INFINITY;
        const remainingRuns = Number.isFinite(effectiveAvailableRuns)
            ? Math.max(0, Math.ceil(requiredRuns - effectiveAvailableRuns))
            : 0;

        const fallbackName = String(cyclesData?.type_name || cyclesData?.typeName || '').trim();
        const blueprintName = String(
            blueprintNames.get(blueprintTypeId)
            || bp?.type_name
            || bp?.typeName
            || fallbackName
            || `Blueprint ${blueprintTypeId}`
        ).trim();

        const entry = {
            blueprintTypeId,
            productTypeId,
            blueprintName,
            requiredRuns,
            ownedRuns: Number.isFinite(ownedRunsSelected) ? Math.max(0, Number(ownedRunsSelected) || 0) : Number.POSITIVE_INFINITY,
            selectedRuns: contractRunsSelected,
            deficitRuns: remainingRuns,
            selectedInConfigure,
            userOwns,
            isCopy,
            hasOriginal,
            required_runs: requiredRuns,
            owned_runs_selected: Number.isFinite(ownedRunsSelected) ? Math.max(0, Number(ownedRunsSelected) || 0) : Number.POSITIVE_INFINITY,
            contract_runs_selected: contractRunsSelected,
            remaining_runs: remainingRuns,
            selected_contract_ids: selectedContractIds,
        };
        rows.push(entry);
        byBlueprintType.set(blueprintTypeId, entry);
    });

    rows.sort((left, right) => String(left.blueprintName).localeCompare(String(right.blueprintName), undefined, { sensitivity: 'base' }));
    CRAFT_BPC_CONTRACT_STATE.coverageRows = rows;
    CRAFT_BPC_CONTRACT_STATE.coverageByBlueprintType = byBlueprintType;
    CRAFT_BPC_CONTRACT_STATE.coverageSignature = nextSignature;

    return { rows, byBlueprintType };
}

function getCanonicalBpcCoverageRows({ force = false } = {}) {
    return rebuildCanonicalBpcCoverageState({ force }).rows;
}

function getCanonicalBpcCoverageByBlueprintType({ force = false } = {}) {
    return rebuildCanonicalBpcCoverageState({ force }).byBlueprintType;
}

function getCanonicalBpcCoverageEntry(blueprintTypeId, { force = false } = {}) {
    const numericBlueprintTypeId = Number(blueprintTypeId) || 0;
    if (!numericBlueprintTypeId) {
        return null;
    }
    return getCanonicalBpcCoverageByBlueprintType({ force }).get(numericBlueprintTypeId) || null;
}

function attachPriceInputListener(input) {
    if (!input || input.dataset.priceListenerAttached === 'true') {
        return;
    }

    bindCraftPriceInputFormatting(input);

    input.addEventListener('input', () => {
        updatePriceInputManualState(input, true);
        input.dataset.numericValue = String(getCraftPriceInputValue(input));

        if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function') {
            const typeId = input.getAttribute('data-type-id');
            if (typeId) {
                const priceType = input.classList.contains('sale-price-unit') ? 'sale' : 'real';
                window.SimulationAPI.setPrice(typeId, priceType, getCraftPriceInputValue(input));
            }
        }

        if (typeof recalcFinancials === 'function') {
            recalcFinancials();
        }
    });

    input.dataset.priceListenerAttached = 'true';
}

function refreshTabsAfterStateChange(options = {}) {
    if (!options.keepComputedNeeded) {
        CRAFT_COMPUTED_NEEDED_ROWS = null;
    }
    // Owned coverage depends on switch states, runs and the payload tree, all of
    // which may have just changed.
    invalidateOwnedAllocation();
    if (typeof refreshTreeOwnedBadges === 'function') {
        refreshTreeOwnedBadges();
    }
    rebuildCanonicalBpcCoverageState({ force: true });
    if (typeof syncConfigureVisibilityWithPlan === 'function') {
        syncConfigureVisibilityWithPlan();
    }
    if (typeof renderConfigureBoughtBpcsSection === 'function') {
        renderConfigureBoughtBpcsSection();
    }
    if (typeof updateMaterialsTabFromState === 'function') {
        updateMaterialsTabFromState();
    }
    if (typeof updateBuildTabFromState === 'function') {
        updateBuildTabFromState();
    }
    if (typeof updateFinancialTabFromState === 'function') {
        updateFinancialTabFromState();
    }
    if (typeof updateNeededTabFromState === 'function') {
        updateNeededTabFromState(Boolean(options.forceNeeded));
    }
    if (typeof renderBuyBpcsTab === 'function') {
        renderBuyBpcsTab();
    }
}

function cloneCraftUiJsonValue(value, fallback = null) {
    if (value === undefined) {
        return fallback;
    }
    try {
        return JSON.parse(JSON.stringify(value));
    } catch (error) {
        return fallback;
    }
}

function getActiveBlueprintTabId() {
    const activeTab = document.querySelector('#bpTabs .nav-link.active');
    if (!activeTab) {
        return 'materials';
    }
    const target = String(activeTab.getAttribute('data-bs-target') || '').trim();
    return target ? target.replace('#tab-', '') : 'materials';
}

function getActiveCraftMainTabName() {
    const activeTab = document.querySelector('#craftMainTabs .nav-link.active');
    if (!activeTab) {
        return 'plan';
    }
    return String(activeTab.getAttribute('data-tab-name') || 'plan').trim() || 'plan';
}

function showBootstrapTab(button) {
    if (!button) {
        return;
    }
    if (window.bootstrap && window.bootstrap.Tab && typeof window.bootstrap.Tab.getOrCreateInstance === 'function') {
        window.bootstrap.Tab.getOrCreateInstance(button).show();
        return;
    }
    button.click();
}

function showBlueprintTab(tabId) {
    const normalizedTabId = String(tabId || '').trim();
    if (!normalizedTabId) {
        return;
    }
    const button = document.querySelector(`#bpTabs .nav-link[data-bs-target="#tab-${normalizedTabId}"]`);
    showBootstrapTab(button);
}

function showCraftMainTab(tabName) {
    const normalizedTabName = String(tabName || '').trim();
    if (!normalizedTabName) {
        return;
    }
    const button = document.querySelector(`#craftMainTabs .nav-link[data-tab-name="${normalizedTabName}"]`);
    showBootstrapTab(button);
}

function persistCraftMainTabState(tabName = null) {
    const resolvedTabName = String(tabName || getActiveCraftMainTabName() || '').trim();
    if (!resolvedTabName) {
        return;
    }
    try {
        localStorage.setItem(getCraftMainTabStorageKey(), resolvedTabName);
    } catch (error) {
        console.error('[CraftBP] Failed to persist main tab state', error);
    }
}

function serializeSelectedBpcContractsState() {
    const payload = {};
    CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.forEach((offerMap, blueprintTypeId) => {
        if (!(offerMap instanceof Map) || offerMap.size === 0) {
            return;
        }
        payload[String(Number(blueprintTypeId) || 0)] = Array.from(offerMap.values()).map((offer) => ({
            blueprint_type_id: Number(offer?.blueprint_type_id) || Number(blueprintTypeId) || 0,
            contract_id: Number(offer?.contract_id) || 0,
            title: String(offer?.title || '').trim(),
            price_total: Number(offer?.price_total) || 0,
            price_per_run: Number(offer?.price_per_run) || 0,
            runs: Math.max(1, Number(offer?.runs) || 1),
            copies: Math.max(1, Number(offer?.copies) || 1),
            me: Number(offer?.me) || 0,
            te: Number(offer?.te) || 0,
            issued_at: String(offer?.issued_at || ''),
            expires_at: String(offer?.expires_at || ''),
            selected_at: Number(offer?.selected_at) || Date.now(),
        })).filter((offer) => offer.contract_id > 0);
    });
    return payload;
}

function applySelectedBpcContractsState(payload) {
    CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType = new Map();
    if (!payload || typeof payload !== 'object') {
        saveSelectedBpcContractsToStorage();
        if (typeof renderConfigureBoughtBpcsSection === 'function') {
            renderConfigureBoughtBpcsSection();
        }
        if (typeof renderBuyBpcsTab === 'function') {
            renderBuyBpcsTab();
        }
        return;
    }

    Object.entries(payload).forEach(([blueprintTypeIdRaw, offersRaw]) => {
        const blueprintTypeId = Number(blueprintTypeIdRaw) || 0;
        if (!blueprintTypeId || !Array.isArray(offersRaw)) {
            return;
        }
        const offerMap = new Map();
        offersRaw.forEach((offerRaw) => {
            const contractId = Number(offerRaw?.contract_id) || 0;
            if (!contractId) {
                return;
            }
            offerMap.set(contractId, {
                blueprint_type_id: blueprintTypeId,
                contract_id: contractId,
                title: String(offerRaw?.title || '').trim(),
                price_total: Number(offerRaw?.price_total) || 0,
                price_per_run: Number(offerRaw?.price_per_run) || 0,
                runs: Math.max(1, Number(offerRaw?.runs) || 1),
                copies: Math.max(1, Number(offerRaw?.copies) || 1),
                me: Number(offerRaw?.me) || 0,
                te: Number(offerRaw?.te) || 0,
                issued_at: String(offerRaw?.issued_at || ''),
                expires_at: String(offerRaw?.expires_at || ''),
                selected_at: Number(offerRaw?.selected_at) || Date.now(),
            });
        });
        if (offerMap.size > 0) {
            CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.set(blueprintTypeId, offerMap);
        }
    });

    saveSelectedBpcContractsToStorage();
    CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.forEach((_offerMap, blueprintTypeId) => {
        if (typeof syncConfigureCardFromSelectedContracts === 'function') {
            syncConfigureCardFromSelectedContracts(blueprintTypeId);
        }
    });
    if (typeof renderConfigureBoughtBpcsSection === 'function') {
        renderConfigureBoughtBpcsSection();
    }
    if (typeof renderBuyBpcsTab === 'function') {
        renderBuyBpcsTab();
    }
}

function serializeBuildPlannerSlotAssignments() {
    const payload = {};
    CRAFT_BUILD_PLANNER_STATE.slotAssignments.forEach((value, characterId) => {
        const numericCharacterId = Number(characterId) || 0;
        if (!numericCharacterId) {
            return;
        }
        payload[String(numericCharacterId)] = Math.max(0, Math.floor(Number(value) || 0));
    });
    return payload;
}

function applyBuildPlannerSlotAssignmentsState(payload) {
    const nextAssignments = new Map();
    Object.entries(payload && typeof payload === 'object' ? payload : {}).forEach(([characterIdRaw, valueRaw]) => {
        const characterId = Number(characterIdRaw) || 0;
        const value = Number(valueRaw);
        if (!characterId || !Number.isFinite(value)) {
            return;
        }
        nextAssignments.set(characterId, Math.max(0, Math.floor(value)));
    });
    CRAFT_BUILD_PLANNER_STATE.slotAssignments = nextAssignments;
    saveBuildPlannerSlotAssignmentsToStorage();
}

function collectStaticCraftInputState() {
    const entries = [];
    document.querySelectorAll(
        '#craftMainTabsContent input[id], #craftMainTabsContent select[id], #craftMainTabsContent textarea[id], '
        + '#saveSimulationModal input[id], #saveSimulationModal select[id], #saveSimulationModal textarea[id], '
        + '#convertMineralsModal input[id], #convertMineralsModal select[id], #convertMineralsModal textarea[id], '
        + '#blueprint-control-form input[id], #blueprint-control-form select[id], #blueprint-control-form textarea[id]'
    ).forEach((element) => {
        if (!element || !element.id || element.closest('#financialItemsBody')) {
            return;
        }
        if (element.type === 'hidden' && element.id !== 'activeTabInput') {
            return;
        }
        const entry = {
            id: element.id,
            tag: element.tagName.toLowerCase(),
            type: String(element.type || '').toLowerCase(),
        };
        if (entry.type === 'checkbox' || entry.type === 'radio') {
            entry.checked = Boolean(element.checked);
        } else {
            entry.value = element.value;
        }
        entries.push(entry);
    });
    return entries;
}

function applyStaticCraftInputState(entries) {
    (Array.isArray(entries) ? entries : []).forEach((entry) => {
        const element = document.getElementById(String(entry?.id || '').trim());
        if (!element) {
            return;
        }
        const inputType = String(entry?.type || '').toLowerCase();
        if (inputType === 'checkbox' || inputType === 'radio') {
            element.checked = Boolean(entry?.checked);
            return;
        }
        element.value = entry?.value == null ? '' : String(entry.value);
    });
}

function collectTreeDetailsState() {
    return Array.from(document.querySelectorAll('#tab-tree details')).map((detailsEl) => Boolean(detailsEl.open));
}

function applyTreeDetailsState(openStates) {
    if (!Array.isArray(openStates)) {
        return;
    }
    document.querySelectorAll('#tab-tree details').forEach((detailsEl, index) => {
        detailsEl.open = Boolean(openStates[index]);
        if (typeof updateDetailsCaret === 'function') {
            updateDetailsCaret(detailsEl);
        }
    });
}

function collectConfigureAccordionState() {
    return Array.from(document.querySelectorAll('#blueprintConfigAccordion .accordion-collapse.show'))
        .map((element) => String(element.id || '').trim())
        .filter(Boolean);
}

function applyConfigureAccordionState(openIds) {
    if (!Array.isArray(openIds)) {
        return;
    }
    const openSet = new Set(openIds.map((value) => String(value || '').trim()).filter(Boolean));
    document.querySelectorAll('#blueprintConfigAccordion .accordion-collapse').forEach((element) => {
        const shouldOpen = openSet.has(String(element.id || '').trim());
        element.classList.toggle('show', shouldOpen);
    });
}

function clearPendingConfigureIndicator() {
    if (!window.craftBPFlags) {
        return;
    }
    window.craftBPFlags.hasPendingMETEChanges = false;
    const indicator = document.querySelector('#configure-tab-btn .pending-changes-indicator');
    if (indicator) {
        indicator.remove();
    }
}

function applyConfigureStateSnapshot(config) {
    if (!config || typeof config !== 'object') {
        return;
    }
    const blueprintConfigs = config.blueprintConfigs && typeof config.blueprintConfigs === 'object'
        ? config.blueprintConfigs
        : {};
    Object.entries(blueprintConfigs).forEach(([typeId, bpConfig]) => {
        const meInput = document.querySelector(`input[name="me_${typeId}"]`);
        if (meInput && bpConfig?.me !== undefined) {
            meInput.value = String(Number(bpConfig.me) || 0);
        }
        const teInput = document.querySelector(`input[name="te_${typeId}"]`);
        if (teInput && bpConfig?.te !== undefined) {
            teInput.value = String(Number(bpConfig.te) || 0);
        }
        const useInput = document.querySelector(`#configure-pane input.bp-use-input[data-blueprint-type-id="${typeId}"]`);
        if (useInput && !useInput.disabled && bpConfig?.use !== undefined) {
            useInput.checked = Boolean(Number(bpConfig.use) || bpConfig.use === true);
        }
    });
    if (config.buildEnvironment && typeof applyBuildEnvironmentToDom === 'function') {
        applyBuildEnvironmentToDom(config.buildEnvironment);
    }
    if (config.industryFee && typeof applyIndustryFeeConfigToDom === 'function') {
        applyIndustryFeeConfigToDom(config.industryFee);
    }
    if (typeof updateBuildEnvironmentSummary === 'function') {
        updateBuildEnvironmentSummary();
    }
    if (typeof syncIndustryFeeManualControls === 'function') {
        syncIndustryFeeManualControls();
    }
    clearPendingConfigureIndicator();
}

function collectManualFinancialStateSnapshot() {
    syncManualFinancialStateFromDom();
    return {
        items: getManualFinancialStateItems().map((item) => cloneCraftUiJsonValue(item, null)).filter(Boolean),
        excludedTypeIds: Array.from(CRAFT_MANUAL_FINANCIAL_STATE.excludedTypeIds.values()),
    };
}

function applyManualFinancialStateSnapshot(snapshot) {
    CRAFT_MANUAL_FINANCIAL_STATE.itemsByRowKey = new Map();
    CRAFT_MANUAL_FINANCIAL_STATE.excludedTypeIds = new Set();

    const items = Array.isArray(snapshot?.items) ? snapshot.items : [];
    items.forEach((item) => {
        upsertManualFinancialStateItem(item);
    });
    (Array.isArray(snapshot?.excludedTypeIds) ? snapshot.excludedTypeIds : []).forEach((typeId) => {
        const numericTypeId = Number(typeId) || 0;
        if (numericTypeId > 0) {
            CRAFT_MANUAL_FINANCIAL_STATE.excludedTypeIds.add(numericTypeId);
        }
    });
}

function collectComputedNeededRowsSnapshot() {
    if (!Array.isArray(CRAFT_COMPUTED_NEEDED_ROWS)) {
        return null;
    }
    return CRAFT_COMPUTED_NEEDED_ROWS
        .map((item) => ({
            typeId: Number(item?.typeId || item?.type_id) || 0,
            typeName: String(item?.typeName || item?.type_name || item?.name || '').trim(),
            quantity: Math.max(0, Math.ceil(Number(item?.quantity || item?.qty || 0) || 0)),
            marketGroup: String(item?.marketGroup || item?.market_group || '').trim(),
        }))
        .filter((item) => item.typeId > 0 && item.typeName && item.quantity > 0);
}

function applyComputedNeededRowsSnapshot(rows) {
    if (!Array.isArray(rows)) {
        CRAFT_COMPUTED_NEEDED_ROWS = null;
        return;
    }
    CRAFT_COMPUTED_NEEDED_ROWS = rows
        .map((item) => ({
            typeId: Number(item?.typeId || item?.type_id) || 0,
            typeName: String(item?.typeName || item?.type_name || item?.name || '').trim(),
            quantity: Math.max(0, Math.ceil(Number(item?.quantity || item?.qty || 0) || 0)),
            marketGroup: String(item?.marketGroup || item?.market_group || '').trim(),
        }))
        .filter((item) => item.typeId > 0 && item.typeName && item.quantity > 0);
}

function collectCustomPriceStateSnapshot() {
    const pricesMap = new Map();

    if (window.SimulationAPI && typeof window.SimulationAPI.getState === 'function') {
        const state = window.SimulationAPI.getState();
        if (state && state.prices) {
            const apiPrices = state.prices instanceof Map ? state.prices : new Map(Object.entries(state.prices));
            apiPrices.forEach((entry, typeIdRaw) => {
                const typeId = Number(typeIdRaw) || 0;
                if (!typeId) {
                    return;
                }
                if (Number.isFinite(entry.real) && entry.real > 0) {
                    pricesMap.set(`real:${typeId}`, {
                        item_type_id: typeId,
                        unit_price: entry.real,
                        is_sale_price: false,
                    });
                }
                if (Number.isFinite(entry.sale) && entry.sale > 0) {
                    pricesMap.set(`sale:${typeId}`, {
                        item_type_id: typeId,
                        unit_price: entry.sale,
                        is_sale_price: true,
                    });
                }
            });
        }
    }

    document.querySelectorAll('input.real-price[data-type-id], input.sale-price-unit[data-type-id]').forEach((input) => {
        const typeId = Number(input.getAttribute('data-type-id')) || 0;
        if (!typeId) {
            return;
        }
        const value = getCraftPriceInputValue(input);
        const isSalePrice = input.classList.contains('sale-price-unit');
        const userModified = input.dataset.userModified === 'true';
        if (!isSalePrice && !userModified) {
            if (!isSalePrice) {
                pricesMap.delete(`real:${typeId}`);
            }
            return;
        }
        if (!Number.isFinite(value) || value <= 0) {
            pricesMap.delete(`${isSalePrice ? 'sale' : 'real'}:${typeId}`);
            return;
        }
        pricesMap.set(`${isSalePrice ? 'sale' : 'real'}:${typeId}`, {
            item_type_id: typeId,
            unit_price: value,
            is_sale_price: isSalePrice,
        });
    });
    return Array.from(pricesMap.values());
}

function applyCustomPriceStateSnapshot(prices) {
    (Array.isArray(prices) ? prices : []).forEach((price) => {
        const typeId = Number(price?.item_type_id || price?.type_id) || 0;
        if (!typeId) {
            return;
        }
        const isSalePrice = Boolean(price?.is_sale_price);
        const value = Number(price?.unit_price) || 0;
        if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function') {
            window.SimulationAPI.setPrice(typeId, isSalePrice ? 'sale' : 'real', value > 0 ? value : 0);
        }
        const selector = isSalePrice ? '.sale-price-unit' : '.real-price';
        const input = document.querySelector(`${selector}[data-type-id="${typeId}"]`);
        if (input) {
            setCraftPriceInputValue(input, value > 0 ? value : 0);
            if (isSalePrice || value > 0) {
                updatePriceInputManualState(input, true);
            }
        }
    });
}

function collectBuildScheduleStateSnapshot() {
    return {
        schedule: cloneCraftUiJsonValue(buildScheduleData, null),
        zoomLevel: Number(ganttZoomLevel) || 1,
        tracking: collectScheduleTrackingStateSnapshot(),
    };
}

function applyBuildScheduleStateSnapshot(snapshot) {
    if (!snapshot || typeof snapshot !== 'object') {
        return;
    }
    ganttZoomLevel = Math.max(0.3, Math.min(Number(snapshot.zoomLevel) || 1, 3));
    buildScheduleData = cloneCraftUiJsonValue(snapshot.schedule, null);
    applyScheduleTrackingStateSnapshot(snapshot.tracking);
    if (buildScheduleData && typeof displayBuildSchedule === 'function') {
        displayBuildSchedule(buildScheduleData);
    }
}

function collectImportFeesStateSnapshot() {
    return {
        cache: cloneCraftUiJsonValue(importFeesCache, null),
        selectedRoutePricingId: getSelectedImportFeesRoutePricingId(),
        actualCost: getImportFeesActualCost(),
        actualCostDirty: importFeesActualCostDirty === true,
    };
}

function applyImportFeesStateSnapshot(snapshot) {
    if (!snapshot || typeof snapshot !== 'object') {
        return;
    }
    importFeesCache = cloneCraftUiJsonValue(snapshot.cache, null);
    importFeesLoading = false;
    importFeesActualCostDirty = snapshot.actualCostDirty === true;

    const routeSelect = document.getElementById('importFeesRouteSelect');
    if (routeSelect) {
        const selectedRoutePricingId = snapshot.selectedRoutePricingId === null || snapshot.selectedRoutePricingId === undefined
            ? ''
            : String(snapshot.selectedRoutePricingId);
        routeSelect.value = selectedRoutePricingId;
    }

    const actualCost = snapshot.actualCost !== undefined
        ? snapshot.actualCost
        : snapshot.manualOverride;
    if (!getSelectedImportFeesRoute()) {
        importFeesCache = null;
        setImportFeesAutoQuoteValue(0);
        setImportFeesActualCost(0, { markDirty: false });
    } else if (actualCost !== undefined) {
        setImportFeesActualCost(actualCost, { markDirty: importFeesActualCostDirty });
    }
    if (typeof updateImportFeesDisplay === 'function') {
        updateImportFeesDisplay();
    }
}

const CRAFT_REPROCESSOR_STATE = {
    profiles: [],
    selectedProfileId: null,
    selectedProfile: null,
    loading: null,
    loaded: false,
};

function getSelectedReprocessorProfile() {
    return CRAFT_REPROCESSOR_STATE.selectedProfile;
}

function getSelectedReprocessorProfileId() {
    return CRAFT_REPROCESSOR_STATE.selectedProfileId;
}

async function fetchReprocessorProfiles() {
    if (CRAFT_REPROCESSOR_STATE.loaded) {
        return CRAFT_REPROCESSOR_STATE.profiles;
    }
    if (CRAFT_REPROCESSOR_STATE.loading) {
        return CRAFT_REPROCESSOR_STATE.loading;
    }
    const endpoint = String(window.BLUEPRINT_DATA?.urls?.reprocessor_profiles || '/indy_hub/api/reprocessor-profiles/').trim();
    CRAFT_REPROCESSOR_STATE.loading = fetch(endpoint, { credentials: 'same-origin' })
        .then((res) => (res.ok ? res.json() : null))
        .then((data) => {
            if (data && Array.isArray(data.profiles)) {
                CRAFT_REPROCESSOR_STATE.profiles = data.profiles;
                CRAFT_REPROCESSOR_STATE.loaded = true;
                populateReprocessorSelectOptions();
                try {
                    const savedId = localStorage.getItem('indyHub_lastReprocessorProfileId');
                    if (savedId && CRAFT_REPROCESSOR_STATE.selectedProfileId === null) {
                        setReprocessorProfileSelection(savedId, { triggerUpdate: false });
                    }
                } catch (e) {
                    // ignore
                }
            }
            return CRAFT_REPROCESSOR_STATE.profiles;
        })
        .catch(() => [])
        .finally(() => {
            CRAFT_REPROCESSOR_STATE.loading = null;
        });
    return CRAFT_REPROCESSOR_STATE.loading;
}

function populateReprocessorSelectOptions() {
    const buySelect = document.getElementById('buyReprocessorSelect');
    const modalSelect = document.getElementById('oreReprocessorSelect');
    const selects = [buySelect, modalSelect].filter(Boolean);

    selects.forEach((sel) => {
        const currentVal = sel.value;
        sel.innerHTML = '<option value="">Manual Refine Rate</option>';

        if (CRAFT_REPROCESSOR_STATE.profiles.length === 0) {
            return;
        }

        const ownGroup = document.createElement('optgroup');
        ownGroup.label = 'My Reprocessors (0% Fee)';
        const publicGroup = document.createElement('optgroup');
        publicGroup.label = 'Public Reprocessing Services';

        let ownCount = 0;
        let publicCount = 0;

        CRAFT_REPROCESSOR_STATE.profiles.forEach((p) => {
            const opt = document.createElement('option');
            opt.value = String(p.id);
            const feeStr = p.is_own ? '0% fee' : `${p.effective_fee_percent}% fee`;
            const yieldStr = `${Number(p.estimated_yield_percent || 0).toFixed(1)}% yield`;
            opt.textContent = `${p.character_name} (${yieldStr}, ${feeStr})`;
            opt.dataset.yieldPercent = String(p.estimated_yield_percent || '');
            opt.dataset.feePercent = String(p.effective_fee_percent || 0);
            opt.dataset.isOwn = p.is_own ? '1' : '0';

            if (p.is_own) {
                ownGroup.appendChild(opt);
                ownCount++;
            } else {
                publicGroup.appendChild(opt);
                publicCount++;
            }
        });

        if (ownCount > 0) {
            sel.appendChild(ownGroup);
        }
        if (publicCount > 0) {
            sel.appendChild(publicGroup);
        }

        if (currentVal && sel.querySelector(`option[value="${currentVal}"]`)) {
            sel.value = currentVal;
        } else if (CRAFT_REPROCESSOR_STATE.selectedProfileId !== null) {
            sel.value = String(CRAFT_REPROCESSOR_STATE.selectedProfileId);
        }
    });

    updateReprocessorBadge();
}

function setReprocessorProfileSelection(profileIdRaw, { triggerUpdate = true } = {}) {
    const pId = profileIdRaw ? parseInt(profileIdRaw, 10) : null;
    const profile = pId ? CRAFT_REPROCESSOR_STATE.profiles.find((p) => p.id === pId) : null;

    CRAFT_REPROCESSOR_STATE.selectedProfileId = profile ? profile.id : null;
    CRAFT_REPROCESSOR_STATE.selectedProfile = profile || null;

    try {
        if (profile) {
            localStorage.setItem('indyHub_lastReprocessorProfileId', String(profile.id));
        } else {
            localStorage.removeItem('indyHub_lastReprocessorProfileId');
        }
    } catch (e) {
        // ignore
    }

    const buySelect = document.getElementById('buyReprocessorSelect');
    const modalSelect = document.getElementById('oreReprocessorSelect');
    const selVal = profile ? String(profile.id) : '';
    if (buySelect && buySelect.value !== selVal) {
        buySelect.value = selVal;
    }
    if (modalSelect && modalSelect.value !== selVal) {
        modalSelect.value = selVal;
    }

    if (profile && profile.estimated_yield_percent) {
        setRefineRateValue(profile.estimated_yield_percent, { syncInputs: true, triggerUpdate: false });
    }

    updateReprocessorBadge();

    if (triggerUpdate) {
        scheduleCraftUiStateSave();
        refreshBuybackAvailabilityWithCurrentRefineRate();
    }
}

function updateReprocessorBadge() {
    const badge = document.getElementById('buyReprocessorFeeBadge');
    if (!badge) return;

    const profile = CRAFT_REPROCESSOR_STATE.selectedProfile;
    if (!profile) {
        badge.classList.add('d-none');
        badge.textContent = '';
        return;
    }

    badge.classList.remove('d-none');
    if (profile.is_own) {
        badge.className = 'badge bg-success-subtle text-success border border-success-subtle text-xs';
        badge.textContent = 'Own Character (0% Fee)';
        badge.title = 'Refining with your own character incurs no service fee.';
    } else {
        const fee = Number(profile.effective_fee_percent || 0);
        badge.className = 'badge bg-warning-subtle text-warning-emphasis border border-warning-subtle text-xs';
        badge.textContent = `${fee.toFixed(1)}% Service Fee`;
        badge.title = `Public reprocessor service fee: ${fee.toFixed(1)}% applied to refining orders.`;
    }
}

function getRefineRateValue() {
    const buyInput = document.getElementById('buyRefineRate');
    if (buyInput && buyInput.value !== '') {
        const val = parseFloat(buyInput.value);
        if (!isNaN(val) && val >= 0 && val <= 100) {
            return val;
        }
    }
    const modalInput = document.getElementById('refineRate');
    if (modalInput && modalInput.value !== '') {
        const val = parseFloat(modalInput.value);
        if (!isNaN(val) && val >= 0 && val <= 100) {
            return val;
        }
    }
    try {
        const saved = localStorage.getItem('indyHub_lastRefineRate');
        if (saved !== null && saved !== '') {
            const val = parseFloat(saved);
            if (!isNaN(val) && val >= 0 && val <= 100) {
                return val;
            }
        }
    } catch (e) {
        // ignore
    }
    return 84.3;
}

function setRefineRateValue(val, { syncInputs = true, triggerUpdate = false } = {}) {
    const parsed = parseFloat(val);
    const num = Math.min(100, Math.max(0, !isNaN(parsed) ? parsed : 84.3));
    const str = String(num);
    try {
        localStorage.setItem('indyHub_lastRefineRate', str);
    } catch (e) {
        // ignore
    }
    if (syncInputs) {
        const buyInput = document.getElementById('buyRefineRate');
        if (buyInput && buyInput.value !== str) {
            buyInput.value = str;
        }
        const modalInput = document.getElementById('refineRate');
        if (modalInput && modalInput.value !== str) {
            modalInput.value = str;
        }
    }
    if (triggerUpdate) {
        scheduleCraftUiStateSave();
        refreshBuybackAvailabilityWithCurrentRefineRate();
    }
}

let refineRateUpdateDebounceTimer = null;
function refreshBuybackAvailabilityWithCurrentRefineRate() {
    if (refineRateUpdateDebounceTimer) {
        clearTimeout(refineRateUpdateDebounceTimer);
    }
    refineRateUpdateDebounceTimer = setTimeout(async () => {
        const neededTypeIds = (CRAFT_COMPUTED_NEEDED_ROWS || []).map((row) => Number(row.typeId) || 0).filter((id) => id > 0);
        const financialTypeIds = Array.from(document.querySelectorAll('#financialItemsBody tr[data-type-id]'))
            .map((tr) => Number(tr.dataset.typeId) || 0)
            .filter((id) => id > 0);
        const typeIds = Array.from(new Set([...neededTypeIds, ...financialTypeIds]));
        if (typeIds.length > 0) {
            await fetchBuybackAvailability(typeIds, { force: true });
            decorateNeededRowsWithBuyback(CRAFT_COMPUTED_NEEDED_ROWS || []);
        }
    }, 250);
}

function collectMineralConversionStateSnapshot() {
    return {
        refineRate: String(getRefineRateValue()),
        reprocessorProfileId: CRAFT_REPROCESSOR_STATE.selectedProfileId !== null ? String(CRAFT_REPROCESSOR_STATE.selectedProfileId) : '',
        result: cloneCraftUiJsonValue(conversionResultData, null),
        appliedState: cloneCraftUiJsonValue(appliedMineralConversionState, null),
    };
}

function applyMineralConversionStateSnapshot(snapshot) {
    if (!snapshot || typeof snapshot !== 'object') {
        return;
    }
    if (snapshot.reprocessorProfileId !== undefined) {
        setReprocessorProfileSelection(snapshot.reprocessorProfileId, { triggerUpdate: false });
    }
    if (snapshot.refineRate !== undefined && snapshot.refineRate !== '') {
        setRefineRateValue(snapshot.refineRate, { syncInputs: true, triggerUpdate: false });
    }
    conversionResultData = cloneCraftUiJsonValue(snapshot.result, null);
    appliedMineralConversionState = cloneCraftUiJsonValue(snapshot.appliedState, null);
    if (conversionResultData && typeof displayConversionResults === 'function') {
        displayConversionResults(conversionResultData);
    }
    if (typeof updateMineralConversionActionButtons === 'function') {
        updateMineralConversionActionButtons();
    }
}

function collectIndustryFeeStateSnapshot() {
    return {
        signature: String(CRAFT_INDUSTRY_FEE_STATE.signature || ''),
        loaded: CRAFT_INDUSTRY_FEE_STATE.loaded === true,
        totalJobCost: Math.max(0, Number(CRAFT_INDUSTRY_FEE_STATE.totalJobCost) || 0),
        totalApiCost: Math.max(0, Number(CRAFT_INDUSTRY_FEE_STATE.totalApiCost) || 0),
        jobs: cloneCraftUiJsonValue(CRAFT_INDUSTRY_FEE_STATE.jobs, []),
        errors: cloneCraftUiJsonValue(CRAFT_INDUSTRY_FEE_STATE.errors, []),
        lastAttemptAtMs: Math.max(0, Number(CRAFT_INDUSTRY_FEE_STATE.lastAttemptAtMs) || 0),
    };
}

function applyIndustryFeeStateSnapshot(snapshot) {
    const hasSnapshot = Boolean(snapshot && typeof snapshot === 'object');
    CRAFT_INDUSTRY_FEE_STATE.loading = false;
    CRAFT_INDUSTRY_FEE_STATE.signature = hasSnapshot ? String(snapshot.signature || '') : '';
    CRAFT_INDUSTRY_FEE_STATE.loaded = hasSnapshot && snapshot.loaded === true;
    CRAFT_INDUSTRY_FEE_STATE.totalJobCost = hasSnapshot
        ? Math.max(0, Number(snapshot.totalJobCost) || 0)
        : 0;
    CRAFT_INDUSTRY_FEE_STATE.totalApiCost = hasSnapshot
        ? Math.max(0, Number(snapshot.totalApiCost) || 0)
        : 0;
    CRAFT_INDUSTRY_FEE_STATE.jobs = hasSnapshot && Array.isArray(snapshot.jobs)
        ? cloneCraftUiJsonValue(snapshot.jobs, [])
        : [];
    CRAFT_INDUSTRY_FEE_STATE.errors = hasSnapshot && Array.isArray(snapshot.errors)
        ? cloneCraftUiJsonValue(snapshot.errors, [])
        : [];
    CRAFT_INDUSTRY_FEE_STATE.lastAttemptAtMs = hasSnapshot
        ? Math.max(0, Number(snapshot.lastAttemptAtMs) || 0)
        : 0;

    syncIndustryFeeManualControls();
    renderIndustryFeeBreakdown();
}

function collectFullUiState() {
    const ownedMaterialsInput = document.getElementById('ownedMaterialsInput');
    const trackingOptIn = document.getElementById('scheduleTrackingOptIn');
    const materialsSourceMode = document.getElementById('materialsSourceMode');
    const materialsSourceLocation = document.getElementById('materialsSourceLocation');
    const materialsSourceContainer = document.getElementById('materialsSourceContainer');
    const selectedOption = materialsSourceLocation?.selectedOptions?.[0];
    const materialsSourceLocationId = selectedOption?.value || materialsSourceLocation?.dataset?.preferredLocation || materialsSourceLocation?.value || '';
    const materialsSourceCharacterId = selectedOption?.dataset?.characterId || materialsSourceLocation?.dataset?.preferredCharacter || '';
    const materialsSourceContainerId = materialsSourceContainer ? String(materialsSourceContainer.value ?? materialsSourceContainer.dataset.preferredContainer ?? '') : '';
    return {
        version: CRAFT_FULL_UI_STATE_VERSION,
        blueprintTab: getActiveBlueprintTabId(),
        craftMainTab: getActiveCraftMainTabName(),
        products: getBasketProducts(),
        staticInputs: collectStaticCraftInputState(),
        configure: (typeof getCurrentMETEConfig === 'function') ? cloneCraftUiJsonValue(getCurrentMETEConfig(), {}) : {},
        buyTypeIds: (typeof getCurrentBuyCraftDecisions === 'function') ? getCurrentBuyCraftDecisions() : [],
        selectedBpcContracts: serializeSelectedBpcContractsState(),
        manualFinancial: collectManualFinancialStateSnapshot(),
        customPrices: collectCustomPriceStateSnapshot(),
        ownedMaterialsText: ownedMaterialsInput ? String(ownedMaterialsInput.value || '') : '',
        materialsSourceMode: materialsSourceMode ? String(materialsSourceMode.value || 'manual') : 'manual',
        materialsSourceLocationId: String(materialsSourceLocationId || ''),
        materialsSourceCharacterId: String(materialsSourceCharacterId || ''),
        materialsSourceContainerId: String(materialsSourceContainerId || ''),
        computedNeededRows: collectComputedNeededRowsSnapshot(),
        buildPlannerSlots: serializeBuildPlannerSlotAssignments(),
        buildSchedule: collectBuildScheduleStateSnapshot(),
        scheduleTracking: { optIn: Boolean(trackingOptIn?.checked) },
        // Private to this user and simulation; never part of share state.
        committedBuyback: collectCommittedBuybackSnapshot(),
        buybackOrders: collectBuybackOrdersSnapshot(),
        importFees: collectImportFeesStateSnapshot(),
        industryFees: collectIndustryFeeStateSnapshot(),
        mineralConversion: collectMineralConversionStateSnapshot(),
        treeDetailsOpen: collectTreeDetailsState(),
        configureAccordionOpenIds: collectConfigureAccordionState(),
        savedAt: new Date().toISOString(),
    };
}

const CRAFT_SHARE_SCHEMA_VERSION = 1;
const CRAFT_SHARE_MAX_BLUEPRINT_CONFIGS = 200;
const CRAFT_SHARE_MAX_RUNS = 1000000;
// Tab names a link may open; mirrors CRAFT_MAIN_TABS on the server.
const CRAFT_SHARE_TABS = ['plan', 'buy', 'build', 'configure', 'buy_bpcs', 'how_to'];
// Scenario assumptions that are safe to share: they describe the plan, not the
// sharer. Deliberately absent: the fee system ID, structure and rigs (the
// sharer's private build location) and slot assignments (per character).
const CRAFT_SHARE_INPUT_ALLOWLIST = {
    industryFeeEnabledInput: 'checkbox',
    industryFeeFacilityTaxInput: 'number',
    industryFeeSecurityInput: 'text',
    industryFeeStructureTypeIdInput: 'text',
    industryFeeSystemCostBonusInput: 'number',
    buildScheduleMode: 'text',
    buildScheduleTargetDays: 'number',
};

function sanitizeShareableInputs(entries) {
    const safe = [];
    (Array.isArray(entries) ? entries : []).forEach((entry) => {
        const id = String(entry?.id || '');
        const kind = Object.prototype.hasOwnProperty.call(CRAFT_SHARE_INPUT_ALLOWLIST, id)
            ? CRAFT_SHARE_INPUT_ALLOWLIST[id]
            : null;
        if (!kind || safe.some((existing) => existing.id === id)) {
            return;
        }
        if (kind === 'checkbox') {
            safe.push({ id, type: 'checkbox', checked: Boolean(entry.checked) });
            return;
        }
        const raw = entry?.value == null ? '' : String(entry.value).slice(0, 32);
        if (kind === 'number') {
            const numeric = Number(raw);
            if (raw !== '' && (!Number.isFinite(numeric) || numeric < 0 || numeric > 1000000)) {
                return;
            }
        } else if (!/^[A-Za-z0-9_.-]*$/.test(raw)) {
            return;
        }
        safe.push({ id, type: kind, value: raw });
    });
    return safe;
}

function sanitizeSharedPrices(prices) {
    return (Array.isArray(prices) ? prices : [])
        .map((price) => ({
            item_type_id: Math.floor(Number(price?.item_type_id ?? price?.itemTypeId) || 0),
            unit_price: Number(price?.unit_price ?? price?.unitPrice),
            is_sale_price: Boolean(price?.is_sale_price ?? price?.isSalePrice),
        }))
        .filter((price) => price.item_type_id > 0 && Number.isFinite(price.unit_price) && price.unit_price >= 0)
        .slice(0, 500);
}

/**
 * Build the shareable ME/TE payload from an explicit allowlist.
 *
 * Only mainME, mainTE and the per-blueprint ME/TE map may travel in a URL.
 * getCurrentMETEConfig() also returns buildEnvironment (selected structure ID
 * and rig keys) and industryFee, which are private to the viewer and must never
 * be serialized. The per-blueprint "use owned BPC/BPO" flag is excluded too:
 * it reveals what the sharer owns, and a viewer's coverage must come from the
 * viewer's own blueprints. Enumerate what is safe rather than pattern-matching.
 */
function collectShareableMeTe(configure) {
    const source = configure && typeof configure === 'object' ? configure : {};
    const clampMe = (value) => Math.max(0, Math.min(10, Math.floor(Number(value) || 0)));
    const clampTe = (value) => Math.max(0, Math.min(20, Math.floor(Number(value) || 0)));

    const blueprintConfigs = {};
    const rawConfigs = source.blueprintConfigs && typeof source.blueprintConfigs === 'object'
        ? source.blueprintConfigs
        : {};
    Object.keys(rawConfigs).slice(0, CRAFT_SHARE_MAX_BLUEPRINT_CONFIGS).forEach((rawTypeId) => {
        const typeId = Math.floor(Number(rawTypeId) || 0);
        if (typeId <= 0) {
            return;
        }
        const entry = rawConfigs[rawTypeId];
        if (!entry || typeof entry !== 'object') {
            return;
        }
        const safeEntry = {};
        if (entry.me !== undefined) safeEntry.me = clampMe(entry.me);
        if (entry.te !== undefined) safeEntry.te = clampTe(entry.te);
        if (Object.keys(safeEntry).length) {
            blueprintConfigs[String(typeId)] = safeEntry;
        }
    });

    return {
        mainME: clampMe(source.mainME),
        mainTE: clampTe(source.mainTE),
        blueprintConfigs,
    };
}

/** Re-validate a decoded me_te payload before it is applied to the DOM. */
function sanitizeSharedMeTe(value) {
    if (!value || typeof value !== 'object') {
        return null;
    }
    return collectShareableMeTe(value);
}

function collectCraftShareState() {
    const full = collectFullUiState();
    const staticInputs = full.staticInputs && typeof full.staticInputs === 'object' ? full.staticInputs : {};
    const configure = full.configure && typeof full.configure === 'object' ? full.configure : {};
    const routeId = Math.floor(Number(full.importFees?.selectedRoutePricingId) || 0);
    return {
        v: CRAFT_SHARE_SCHEMA_VERSION,
        blueprint_type_id: Math.floor(Number(getCurrentBlueprintTypeId()) || 0),
        runs: Math.max(1, Math.min(CRAFT_SHARE_MAX_RUNS, Math.floor(Number(staticInputs.runs || document.getElementById('runsInput')?.value) || 1))),
        tab: CRAFT_SHARE_TABS.includes(full.craftMainTab) ? full.craftMainTab : 'plan',
        products: Array.isArray(full.products) ? full.products.map(p => ({
            blueprint_type_id: Math.floor(Number(p.blueprint_type_id || p.type_id) || 0),
            blueprint_name: String(p.blueprint_name || p.name || '').slice(0, 100),
            runs: Math.max(1, Math.min(CRAFT_SHARE_MAX_RUNS, Math.floor(Number(p.runs) || 1))),
            product_type_id: p.product_type_id ? Math.floor(Number(p.product_type_id) || 0) : undefined,
        })).filter(p => p.blueprint_type_id > 0) : undefined,
        buy: Array.isArray(full.buyTypeIds) ? full.buyTypeIds.map((id) => Math.floor(Number(id))).filter((id) => id > 0) : [],
        me_te: collectShareableMeTe(configure),
        prices: sanitizeSharedPrices(full.customPrices),
        inputs: sanitizeShareableInputs(full.staticInputs),
        shipping: routeId > 0 ? { route: routeId } : null,
        display: {
            tree_open: Array.isArray(full.treeDetailsOpen)
                ? (() => {
                    const list = full.treeDetailsOpen.slice(0, 200).map(Boolean);
                    let lastTrue = -1;
                    for (let i = list.length - 1; i >= 0; i--) {
                        if (list[i]) {
                            lastTrue = i;
                            break;
                        }
                    }
                    return lastTrue >= 0 ? list.slice(0, lastTrue + 1) : [];
                })()
                : [],
            configure_open: Array.isArray(full.configureAccordionOpenIds) ? full.configureAccordionOpenIds.slice(0, 100) : [],
        },
    };
}

function encodeCraftShareState(state) {
    const json = JSON.stringify(state);
    const bytes = new TextEncoder().encode(json);
    let binary = '';
    bytes.forEach((byte) => { binary += String.fromCharCode(byte); });
    return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

function decodeCraftShareState(encoded) {
    if (!encoded || String(encoded).length > 12000) return null;
    try {
        const padded = String(encoded).replace(/-/g, '+').replace(/_/g, '/') + '='.repeat((4 - String(encoded).length % 4) % 4);
        const bytes = Uint8Array.from(atob(padded), (char) => char.charCodeAt(0));
        const state = JSON.parse(new TextDecoder().decode(bytes));
        if (!state || state.v !== CRAFT_SHARE_SCHEMA_VERSION || !Number.isInteger(state.blueprint_type_id) || state.blueprint_type_id < 1) return null;
        // Decode is at least as strict as encode: a hand-edited or tampered
        // link is normalized, never trusted.
        state.runs = Math.max(1, Math.min(CRAFT_SHARE_MAX_RUNS, Math.floor(Number(state.runs) || 1)));
        state.tab = CRAFT_SHARE_TABS.includes(state.tab) ? state.tab : 'plan';
        if (Array.isArray(state.products)) {
            state.products = state.products.map((p) => ({
                blueprint_type_id: Math.floor(Number(p.blueprint_type_id || p.type_id) || 0),
                blueprint_name: String(p.blueprint_name || p.name || '').slice(0, 100),
                runs: Math.max(1, Math.min(CRAFT_SHARE_MAX_RUNS, Math.floor(Number(p.runs) || 1))),
                product_type_id: p.product_type_id ? Math.floor(Number(p.product_type_id) || 0) : undefined,
            })).filter((p) => p.blueprint_type_id > 0);
        }
        state.buy = Array.isArray(state.buy) ? state.buy.filter((id) => Number.isInteger(id) && id > 0).slice(0, 5000) : [];
        state.prices = sanitizeSharedPrices(state.prices);
        state.inputs = sanitizeShareableInputs(state.inputs);
        const routeId = Math.floor(Number(state.shipping?.route) || 0);
        state.shipping = routeId > 0 ? { route: routeId } : null;
        state.display = {
            tree_open: Array.isArray(state.display?.tree_open) ? state.display.tree_open.map(Boolean).slice(0, 200) : [],
            configure_open: Array.isArray(state.display?.configure_open)
                ? state.display.configure_open.filter((id) => typeof id === 'string' && /^[A-Za-z0-9_-]{1,64}$/.test(id)).slice(0, 100)
                : [],
        };
        // Re-run the allowlist on decode so a hand-edited link cannot smuggle
        // buildEnvironment/industryFee keys back into the configure snapshot.
        state.me_te = sanitizeSharedMeTe(state.me_te);
        return state;
    } catch (error) {
        return null;
    }
}

// Kept well below the ~2000-char floor some proxies impose on paths but above
// what a normal scenario needs; the decoder tolerates a little more (12000).
const CRAFT_SHARE_MAX_ENCODED_LENGTH = 2200;

/**
 * Shed optional parts of the share payload, least valuable first, until it fits.
 *
 * Compressing instead would mean CompressionStream, which is async (this is
 * called synchronously from click handlers) and unavailable on older browsers.
 * Shedding is deterministic and lets us tell the user exactly what was left out.
 * Buy/Produce decisions are never shed — they are the point of the link.
 */
function buildCraftShareEncoding() {
    const state = collectCraftShareState();
    const steps = [
        {
            label: __('expanded sections'),
            shed: (target) => {
                target.display = { tree_open: [], configure_open: [] };
            },
        },
        {
            label: __('tax, shipping and schedule assumptions'),
            shed: (target) => {
                target.inputs = [];
                target.shipping = null;
            },
        },
        {
            label: __('price overrides'),
            shed: (target) => {
                target.prices = [];
            },
        },
        {
            label: __('per-blueprint ME/TE'),
            shed: (target) => {
                if (target.me_te) {
                    target.me_te.blueprintConfigs = {};
                }
            },
        },
    ];

    let encoded = encodeCraftShareState(state);
    const dropped = [];
    for (const step of steps) {
        if (encoded.length <= CRAFT_SHARE_MAX_ENCODED_LENGTH) {
            break;
        }
        step.shed(state);
        dropped.push(step.label);
        encoded = encodeCraftShareState(state);
    }

    if (encoded.length > CRAFT_SHARE_MAX_ENCODED_LENGTH) {
        return null;
    }
    return { encoded, dropped };
}

/**
 * Rewrite the address bar with the current safe state.
 *
 * Returns {dropped: string[]} on success or null when even the minimal payload
 * is too long. The full state is rebuilt from scratch on every call, so a
 * previously shared setting can never be silently lost from the link.
 */
function updateCraftShareUrl() {
    const result = buildCraftShareEncoding();
    if (!result) {
        return null;
    }
    const url = new URL(window.location.pathname, window.location.origin);
    url.searchParams.set('share', result.encoded);
    window.history.replaceState(window.history.state, '', url.toString());
    return { dropped: result.dropped };
}

function clearCraftShareUrl() {
    const url = new URL(window.location.href);
    url.searchParams.delete('share');
    window.history.replaceState(window.history.state, '', url.toString());
}

function restoreCraftShareState() {
    const encoded = getCurrentQueryParam('share');
    const state = decodeCraftShareState(encoded);
    if (!state) return false;
    if (state.blueprint_type_id !== Math.floor(Number(getCurrentBlueprintTypeId()) || 0)) return false;
    // Runs go through applyFullUiState's staticInputs so the write happens
    // inside the restoreInProgress window. Dispatching a synthetic 'change' on
    // #runsInput instead fired markMETEChanges, which flagged phantom pending
    // config edits and scheduled an 80ms refresh that landed *after* the
    // restore and clobbered the decisions it had just applied.
    // Only safe scenario fields are applied. Private configuration (build
    // location, owned BPC use, materials source, characters) stays the
    // viewer's own, from their preferences and inventory.
    applyFullUiState({
        staticInputs: [{ id: 'runsInput', value: String(state.runs) }, ...state.inputs],
        products: state.products || undefined,
        buyTypeIds: state.buy,
        craftMainTab: state.tab,
        configure: state.me_te || undefined,
        customPrices: state.prices,
        importFees: state.shipping ? { selectedRoutePricingId: state.shipping.route } : undefined,
        treeDetailsOpen: state.display?.tree_open || [],
        configureAccordionOpenIds: state.display?.configure_open || [],
    });
    // One deliberate refresh once the restore has settled.
    if (typeof refreshTabsAfterStateChange === 'function') {
        refreshTabsAfterStateChange({ forceNeeded: true, keepComputedNeeded: true });
    }
    return true;
}

function applyFullUiState(snapshot, options = {}) {
    if (!snapshot || typeof snapshot !== 'object') {
        return false;
    }

    const keepComputedNeeded = Array.isArray(snapshot.computedNeededRows);
    CRAFT_FULL_UI_STATE.restoreInProgress = true;

    try {
        if (Array.isArray(snapshot.products) && snapshot.products.length > 0) {
            setBasketProducts(snapshot.products, { triggerRefresh: false });
        }
        applyStaticCraftInputState(snapshot.staticInputs);
        if (typeof updateBuildScheduleModeControls === 'function') {
            updateBuildScheduleModeControls();
        }
        applyConfigureStateSnapshot(snapshot.configure);

        const ownedMaterialsInput = document.getElementById('ownedMaterialsInput');
        if (ownedMaterialsInput && snapshot.ownedMaterialsText !== undefined) {
            ownedMaterialsInput.value = String(snapshot.ownedMaterialsText || '');
            if (snapshot.materialsSourceMode === 'designated_bay' && ownedMaterialsInput.value.trim().length > 0) {
                ownedMaterialsInput.dataset.sourceLoaded = 'validated';
            }
        }

        if (Array.isArray(snapshot.buyTypeIds) && typeof applyBuyCraftStateToTree === 'function') {
            applyBuyCraftStateToTree(snapshot.buyTypeIds);
        }

        applyCustomPriceStateSnapshot(snapshot.customPrices);
        applySelectedBpcContractsState(snapshot.selectedBpcContracts);
        applyManualFinancialStateSnapshot(snapshot.manualFinancial);
        applyComputedNeededRowsSnapshot(snapshot.computedNeededRows);

        if (window.SimulationAPI && typeof window.SimulationAPI.refreshFromDom === 'function') {
            window.SimulationAPI.refreshFromDom();
        }

        refreshTabsAfterStateChange({
            forceNeeded: true,
            keepComputedNeeded,
        });

        applyCustomPriceStateSnapshot(snapshot.customPrices);
        applyIndustryFeeStateSnapshot(snapshot.industryFees);

        if (typeof recalcFinancials === 'function') {
            recalcFinancials();
        }
        if (typeof renderBuyBpcsTab === 'function') {
            renderBuyBpcsTab();
        }

        applyBuildPlannerSlotAssignmentsState(snapshot.buildPlannerSlots);
        if (typeof updateBuildTabFromState === 'function') {
            updateBuildTabFromState();
        }

        applyImportFeesStateSnapshot(snapshot.importFees);
        applyBuildScheduleStateSnapshot(snapshot.buildSchedule);
        const trackingOptIn = document.getElementById('scheduleTrackingOptIn');
        if (trackingOptIn && snapshot.scheduleTracking && typeof snapshot.scheduleTracking === 'object') {
            trackingOptIn.checked = snapshot.scheduleTracking.optIn === true;
        }
        if (typeof window.applyMaterialsSourceSelection === 'function') {
            window.applyMaterialsSourceSelection({
                mode: snapshot.materialsSourceMode,
                locationId: snapshot.materialsSourceLocationId,
                characterId: snapshot.materialsSourceCharacterId,
                containerId: snapshot.materialsSourceContainerId,
            });
        } else {
            const materialsSourceMode = document.getElementById('materialsSourceMode');
            if (materialsSourceMode && ['manual', 'designated_bay'].includes(String(snapshot.materialsSourceMode || ''))) {
                materialsSourceMode.value = String(snapshot.materialsSourceMode);
            }
            const materialsSourceLocation = document.getElementById('materialsSourceLocation');
            if (materialsSourceLocation && snapshot.materialsSourceLocationId) {
                materialsSourceLocation.dataset.preferredLocation = String(snapshot.materialsSourceLocationId);
                if (snapshot.materialsSourceCharacterId) {
                    materialsSourceLocation.dataset.preferredCharacter = String(snapshot.materialsSourceCharacterId);
                }
            }
            const materialsSourceContainer = document.getElementById('materialsSourceContainer');
            if (materialsSourceContainer && snapshot.materialsSourceContainerId !== undefined) {
                materialsSourceContainer.dataset.preferredContainer = String(snapshot.materialsSourceContainerId || '');
                materialsSourceContainer.value = String(snapshot.materialsSourceContainerId || '');
            }
        }
        applyMineralConversionStateSnapshot(snapshot.mineralConversion);
        if (snapshot.committedBuyback) {
            applyCommittedBuybackSnapshot(snapshot.committedBuyback);
        }
        applyBuybackOrdersSnapshot(snapshot.buybackOrders);
        applyCommittedBuybackToSimulation();
        applyTreeDetailsState(snapshot.treeDetailsOpen);
        applyConfigureAccordionState(snapshot.configureAccordionOpenIds);

        const blueprintSearchInput = document.getElementById('blueprintSearchInput');
        if (blueprintSearchInput) {
            blueprintSearchInput.dispatchEvent(new Event('input', { bubbles: true }));
        }

        if (snapshot.blueprintTab) {
            showBlueprintTab(snapshot.blueprintTab);
        }
        if (snapshot.craftMainTab) {
            showCraftMainTab(snapshot.craftMainTab);
            persistCraftMainTabState(snapshot.craftMainTab);
        }
    } finally {
        CRAFT_FULL_UI_STATE.restoreInProgress = false;
    }

    if (options.persistAfterApply) {
        scheduleCraftUiStateSave(0);
    }
    return true;
}

function saveCraftUiStateToStorage() {
    if (CRAFT_FULL_UI_STATE.restoreInProgress) {
        return null;
    }
    const payload = collectFullUiState();
    persistCraftMainTabState(payload.craftMainTab);
    try {
        localStorage.setItem(getCraftFullUiStateStorageKey(), JSON.stringify(payload));
        return payload;
    } catch (error) {
        console.error('[CraftBP] Failed to persist full UI state', error);
        return null;
    }
}

function loadCraftUiStateFromStorage() {
    if (CRAFT_FULL_UI_STATE.restoreAttempted) {
        return false;
    }
    CRAFT_FULL_UI_STATE.restoreAttempted = true;
    try {
        const raw = localStorage.getItem(getCraftFullUiStateStorageKey());
        if (!raw) {
            return false;
        }
        const parsed = JSON.parse(raw);
        return applyFullUiState(parsed);
    } catch (error) {
        console.error('[CraftBP] Failed to restore full UI state', error);
        return false;
    }
}

function scheduleCraftUiStateSave(delayMs = 400) {
    if (CRAFT_FULL_UI_STATE.restoreInProgress) {
        return;
    }
    if (CRAFT_FULL_UI_STATE.saveTimer) {
        window.clearTimeout(CRAFT_FULL_UI_STATE.saveTimer);
    }
    CRAFT_FULL_UI_STATE.saveTimer = window.setTimeout(() => {
        CRAFT_FULL_UI_STATE.saveTimer = null;
        saveCraftUiStateToStorage();
    }, Math.max(0, Number(delayMs) || 0));
}

function eventTargetIsCraftPersistable(target) {
    if (!(target instanceof Element)) {
        return false;
    }
    return Boolean(
        target.closest('#craftMainTabs')
        || target.closest('#craftMainTabsContent')
        || target.closest('#bpTabs')
        || target.closest('#saveSimulationModal')
        || target.closest('#convertMineralsModal')
        || target.closest('#blueprint-control-form')
    );
}

function initializeCraftUiStatePersistence() {
    if (CRAFT_FULL_UI_STATE.autosaveInitialized) {
        return;
    }
    CRAFT_FULL_UI_STATE.autosaveInitialized = true;

    const handleEvent = (event) => {
        if (!eventTargetIsCraftPersistable(event.target)) {
            return;
        }
        const delay = (event.type === 'input') ? 800 : 300;
        scheduleCraftUiStateSave(delay);
    };

    document.addEventListener('input', handleEvent, true);
    document.addEventListener('change', handleEvent, true);
    document.addEventListener('click', handleEvent, true);
    document.addEventListener('toggle', handleEvent, true);
    document.addEventListener('shown.bs.tab', handleEvent, true);
    window.addEventListener('beforeunload', () => {
        saveCraftUiStateToStorage();
    });

    window.setTimeout(() => {
        loadCraftUiStateFromStorage();
    }, 0);
}

/**
 * Public API for configuration
 */
window.CraftBP = {
    init: function(config) {
        CRAFT_BP.fuzzworkUrl = config.fuzzworkPriceUrl;
        CRAFT_BP.productTypeId = config.productTypeId;

        // Initialize financial calculations after configuration
        initializeFinancialCalculations();
        initializeCraftUiStatePersistence();
    },

    loadFuzzworkPrices: function(typeIds) {
        return fetchAllPrices(typeIds);
    },

    refreshFinancials: function() {
        if (window.SimulationAPI && typeof window.SimulationAPI.refreshFromDom === 'function') {
            window.SimulationAPI.refreshFromDom();
        }
        recalcFinancials();
    },

    refreshTabs: function(options = {}) {
        refreshTabsAfterStateChange(options);
    },

    markPriceOverride: function(element, isManual = true) {
        updatePriceInputManualState(element, isManual);
    },

    pushStatus: function(message, variant = 'info') {
        const event = new CustomEvent('CraftBP:status', {
            detail: {
                message,
                variant
            }
        });
        document.dispatchEvent(event);
    },

    getScopedStorageKey: function(prefix) {
        return getScopedCraftStorageKey(prefix);
    },

    collectFullUiState: function() {
        return collectFullUiState();
    },
    collectShareState: collectCraftShareState,
    updateShareUrl: updateCraftShareUrl,
    clearShareUrl: clearCraftShareUrl,
    restoreShareUrl: restoreCraftShareState,

    applyFullUiState: function(state, options = {}) {
        return applyFullUiState(state, options);
    },

    saveDraftState: function() {
        return saveCraftUiStateToStorage();
    },

    loadDraftState: function() {
        return loadCraftUiStateFromStorage();
    },

    getOwnedMaterialsRemainderRows: function() {
        return buildNeededPurchasesState().leftoverOwnedRows;
    },

    scheduleDraftSave: function(delayMs = 150) {
        scheduleCraftUiStateSave(delayMs);
    },

    isRestoreInProgress: function() {
        return Boolean(CRAFT_FULL_UI_STATE.restoreInProgress);
    },

    setSimulationScope: function(simulationId, options = {}) {
        const migrateCurrentState = options.migrateCurrentState !== false;
        setCraftSimulationScope(simulationId);

        if (migrateCurrentState) {
            if (typeof getCurrentMETEConfig === 'function') {
                const storageKey = getScopedCraftStorageKey('craft_bp_config');
                try {
                    localStorage.setItem(storageKey, JSON.stringify(getCurrentMETEConfig()));
                } catch (error) {
                    console.error('[CraftBP] Failed to persist configure state for simulation scope', error);
                }
            }
            if (typeof saveSelectedBpcContractsToStorage === 'function') {
                saveSelectedBpcContractsToStorage();
            }
            if (typeof saveBuyCraftStateToStorage === 'function') {
                saveBuyCraftStateToStorage();
            }
            saveCraftUiStateToStorage();
            return;
        }

        if (typeof loadSelectedBpcContractsFromStorage === 'function') {
            loadSelectedBpcContractsFromStorage();
        }
        if (typeof loadBuyCraftStateFromStorage === 'function' && typeof applyBuyCraftStateToTree === 'function') {
            const savedBuyTypeIds = loadBuyCraftStateFromStorage();
            if (savedBuyTypeIds.length > 0) {
                applyBuyCraftStateToTree(savedBuyTypeIds);
            }
        }
        if (typeof renderBuyBpcsTab === 'function') {
            renderBuyBpcsTab();
        }
    }
};

/**
 * Initialize the application
 */
document.addEventListener('DOMContentLoaded', function() {
    // Capture the initial dashboard Materials ordering before any UI updates replace the markup.
    try {
        getDashboardMaterialsOrdering();
    } catch (e) {
        // ignore
    }

    initializeBlueprintIcons();
    initializeCollapseHandlers();
    ensureCraftSelectionScope();
    initializeBuyCraftSwitches();
    restoreBuyCraftStateFromURL();
    loadSelectedBpcContractsFromStorage();
    initializeBuyBpcsTab();
    syncConfigureVisibilityWithPlan();
    if (window.SimulationAPI && typeof window.SimulationAPI.refreshFromDom === 'function') {
        window.SimulationAPI.refreshFromDom();
    }
    if (typeof updateMaterialsTabFromState === 'function') {
        updateMaterialsTabFromState();
    }
    if (typeof updateBuildTabFromState === 'function') {
        updateBuildTabFromState();
    }
    // Financial calculations will be initialized via CraftBP.init()
    initBasketToolbar();
});

/**
 * Initialize blueprint icon error handling
 */
function initializeBlueprintIcons() {
    document.querySelectorAll('.blueprint-icon img').forEach(function(img) {
        img.onerror = function() {
            this.style.display = 'none';
            if (this.nextElementSibling) {
                this.nextElementSibling.style.display = 'flex';
            }
        };
    });
}

/**
 * Initialize buy/craft switch handlers for material tree
 * DISABLED - Now handled by template event listeners to prevent page reloads
 */
function initializeBuyCraftSwitches() {
    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        console.warn('Tree tab not found; skipping buy/craft switch initialization');
        return;
    }

    if (treeTab.dataset.switchesInitialized === 'true') {
        refreshTreeSwitchHierarchy();
        return;
    }
    treeTab.dataset.switchesInitialized = 'true';

    window.refreshTreeSwitchHierarchy = refreshTreeSwitchHierarchy;

    const switches = Array.from(treeTab.querySelectorAll('input.mat-switch'));
    switches.forEach(sw => {
        if (!sw.dataset.userState) {
            if (sw.disabled && sw.closest('.mat-switch-group')?.querySelector('.mode-label')?.textContent?.trim().toLowerCase() === 'useless') {
                sw.dataset.userState = 'useless';
                sw.dataset.fixedMode = 'useless';
            } else {
                sw.dataset.userState = sw.checked ? 'prod' : 'buy';
            }
        }
        if (!sw.dataset.parentLockDepth) {
            sw.dataset.parentLockDepth = '0';
        }
        if (!sw.dataset.lockedByParent) {
            sw.dataset.lockedByParent = 'false';
        }
        if (!sw.dataset.initialUserDisabled) {
            sw.dataset.initialUserDisabled = sw.disabled ? 'true' : 'false';
        }
        updateSwitchLabel(sw);
    });

    refreshTreeSwitchHierarchy();

    treeTab.addEventListener('change', handleTreeSwitchChange, true);
}

function shouldApplySwitchSelectionToAllInstances() {
    const checkbox = document.getElementById('applySwitchToAllInstances');
    return Boolean(checkbox && checkbox.checked);
}

function applySwitchStateToTypeInstances(typeId, state) {
    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        return;
    }

    const numericTypeId = Number(typeId) || 0;
    if (!numericTypeId) {
        return;
    }

    const desiredState = state === 'buy' ? 'buy' : 'prod';
    const matches = Array.from(
        treeTab.querySelectorAll(`input.mat-switch[data-type-id="${numericTypeId}"]`)
    );

    matches.forEach((switchEl) => {
        if (!switchEl || switchEl.dataset.fixedMode === 'useless') {
            return;
        }
        switchEl.dataset.userState = desiredState;
        switchEl.checked = desiredState !== 'buy';
        updateSwitchLabel(switchEl);
    });
}

function handleTreeSwitchChange(event) {
    const switchEl = event.target;
    if (!switchEl || !switchEl.classList || !switchEl.classList.contains('mat-switch')) {
        return;
    }

    if (switchEl.disabled || switchEl.dataset.fixedMode === 'useless') {
        event.preventDefault();
        return;
    }

    const newState = switchEl.checked ? 'prod' : 'buy';
    const typeId = Number(switchEl.getAttribute('data-type-id') || 0);

    if (shouldApplySwitchSelectionToAllInstances() && typeId > 0) {
        applySwitchStateToTypeInstances(typeId, newState);
    } else {
        switchEl.dataset.userState = newState;
        updateSwitchLabel(switchEl);
    }

    refreshTreeSwitchHierarchy();

    if (window.SimulationAPI && typeof window.SimulationAPI.refreshFromDom === 'function') {
        window.SimulationAPI.refreshFromDom();
    }

    saveBuyCraftStateToStorage();
    refreshTabsAfterStateChange();
}

function refreshTreeSwitchHierarchy() {
    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        return;
    }

    const switches = Array.from(treeTab.querySelectorAll('input.mat-switch'));
    switches.forEach(applyParentLockState);
    refreshTreeBlueprintContextLabels();
    refreshTreeQuantityLabels();
    refreshTreeOwnedBadges();
}

if (typeof window !== 'undefined' && !window.refreshTreeSwitchHierarchy) {
    window.refreshTreeSwitchHierarchy = refreshTreeSwitchHierarchy;
}

function applyParentLockState(switchEl) {
    const group = switchEl.closest('.mat-switch-group');
    const toggleContainer = group ? group.querySelector('.form-switch') : null;
    const isFixedUseless = switchEl.dataset.fixedMode === 'useless' || switchEl.dataset.userState === 'useless';
    if (isFixedUseless) {
        switchEl.disabled = true;
        switchEl.checked = false;
        switchEl.dataset.lockedByParent = 'false';
        switchEl.dataset.parentLockDepth = '0';
        if (toggleContainer) {
            toggleContainer.classList.add('d-none');
        }
        updateSwitchLabel(switchEl);
        return;
    }

    const ancestorBuyCount = countBuyAncestors(switchEl);
    if (ancestorBuyCount > 0) {
        switchEl.disabled = true;
        switchEl.checked = false;
        switchEl.dataset.lockedByParent = 'true';
        switchEl.dataset.parentLockDepth = String(ancestorBuyCount);
        if (toggleContainer) {
            toggleContainer.classList.add('d-none');
        }
    } else {
        const desiredState = switchEl.dataset.userState || (switchEl.checked ? 'prod' : 'buy');
        switchEl.disabled = false;
        switchEl.dataset.lockedByParent = 'false';
        switchEl.dataset.parentLockDepth = '0';
        switchEl.checked = desiredState !== 'buy';
        if (toggleContainer) {
            toggleContainer.classList.remove('d-none');
        }
    }

    updateSwitchLabel(switchEl);
}

function countBuyAncestors(switchEl) {
    let count = 0;
    let currentDetail = switchEl.closest('details');
    if (!currentDetail) {
        return 0;
    }

    currentDetail = currentDetail.parentElement ? currentDetail.parentElement.closest('details') : null;
    while (currentDetail) {
        const ancestorSwitch = currentDetail.querySelector('summary input.mat-switch');
        if (ancestorSwitch) {
            const ancestorMode = ancestorSwitch.dataset.fixedMode;
            const ancestorForced = ancestorSwitch.dataset.lockedByParent === 'true';
            const ancestorIsBuy = (!ancestorSwitch.checked) || ancestorMode === 'useless';
            if (ancestorIsBuy || ancestorForced) {
                count += 1;
            }
        }
        currentDetail = currentDetail.parentElement ? currentDetail.parentElement.closest('details') : null;
    }

    return count;
}

function updateDetailsCaret(detailsEl) {
    if (!detailsEl) {
        return;
    }
    const icon = detailsEl.querySelector(':scope > summary .summary-icon i');
    if (!icon) {
        return;
    }
    icon.classList.remove('fa-caret-right', 'fa-caret-down');
    icon.classList.add(detailsEl.open ? 'fa-caret-down' : 'fa-caret-right');
}

function refreshTreeSummaryIcons() {
    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        return;
    }
    treeTab.querySelectorAll('details').forEach(updateDetailsCaret);
}

function expandAllTreeNodes() {
    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        return;
    }
    treeTab.querySelectorAll('details').forEach(detailsEl => {
        if (!detailsEl.open) {
            detailsEl.open = true;
        }
        updateDetailsCaret(detailsEl);
    });
}

function collapseAllTreeNodes() {
    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        return;
    }
    treeTab.querySelectorAll('details').forEach(detailsEl => {
        if (detailsEl.open) {
            detailsEl.open = false;
        }
        updateDetailsCaret(detailsEl);
    });
}

function setTreeModeForAll(mode) {
    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        return;
    }

    const desiredState = mode === 'buy' ? 'buy' : 'prod';
    const switches = Array.from(treeTab.querySelectorAll('input.mat-switch'));

    switches.forEach(sw => {
        if (sw.dataset.fixedMode === 'useless') {
            return;
        }
        sw.dataset.userState = desiredState;
        sw.checked = desiredState !== 'buy';
    });

    refreshTreeSwitchHierarchy();
    if (window.SimulationAPI && typeof window.SimulationAPI.refreshFromDom === 'function') {
        window.SimulationAPI.refreshFromDom();
    }

    saveBuyCraftStateToStorage();
    refreshTabsAfterStateChange();
}

async function optimizeProfitabilityConfig() {
    // Heuristic optimizer: choose Buy vs Prod per craftable node by comparing
    // Compare buy cost with the best sub-tree production cost. Surplus is
    // reported separately and does not increase profit.
    // Uses current run count + ME/TE because those are already baked into materials_tree quantities.

    const tree = window.BLUEPRINT_DATA?.materials_tree;
    if (!Array.isArray(tree) || tree.length === 0) {
        if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
            window.CraftBP.pushStatus(__('No production tree to optimize'), 'warning');
        }
        return;
    }

    if (!window.SimulationAPI || typeof window.SimulationAPI.getPrice !== 'function' || typeof window.SimulationAPI.setPrice !== 'function') {
        if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
            window.CraftBP.pushStatus(__('Prices are not ready yet'), 'warning');
        }
        return;
    }

    // Ensure we read any manual overrides already present in the DOM.
    if (typeof window.SimulationAPI.refreshFromDom === 'function') {
        window.SimulationAPI.refreshFromDom();
    }

    // Preload buy prices for every node in the tree.
    // This avoids optimizing with missing prices (which can incorrectly bias toward PROD).
    function collectTypeIds(nodes, out = new Set()) {
        (Array.isArray(nodes) ? nodes : []).forEach(node => {
            const tid = Number(node?.type_id || node?.typeId) || 0;
            if (tid > 0) {
                out.add(String(tid));
            }
            const kids = node && (node.sub_materials || node.subMaterials);
            if (Array.isArray(kids) && kids.length) {
                collectTypeIds(kids, out);
            }
        });
        return out;
    }

    const allTypeIds = Array.from(collectTypeIds(tree));
    if (typeof fetchAllPrices === 'function' && allTypeIds.length > 0) {
        try {
            const optimizeBtn = document.getElementById('optimize-profit');
            if (optimizeBtn) {
                optimizeBtn.disabled = true;
            }
            if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
                window.CraftBP.pushStatus(__('Loading market prices for optimization…'), 'info');
            }

            const prices = await fetchAllPrices(allTypeIds);
            // Stash fuzzwork prices so getBuyPrice can fall back to them.
            allTypeIds.forEach(tid => {
                const raw = prices[tid] ?? prices[String(parseInt(tid, 10))];
                const price = raw != null ? (parseFloat(raw) || 0) : 0;
                if (price > 0) {
                    window.SimulationAPI.setPrice(tid, 'fuzzwork', price);
                }
            });

            // Re-read DOM again so manual overrides (real/sale) keep priority.
            if (typeof window.SimulationAPI.refreshFromDom === 'function') {
                window.SimulationAPI.refreshFromDom();
            }
            if (optimizeBtn) {
                optimizeBtn.disabled = false;
            }
        } catch (error) {
            const optimizeBtn = document.getElementById('optimize-profit');
            if (optimizeBtn) {
                optimizeBtn.disabled = false;
            }
            if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
                window.CraftBP.pushStatus(__('Failed to load prices for optimization'), 'warning');
            }
        }
    }

    const productTypeId = Number(CRAFT_BP.productTypeId) || 0;

    // For optimization we need to distinguish BUY vs SELL prices.
    // BUY: prefer real (manual buy override) then fuzzwork, never fall back to sale.
    // SELL: prefer sale (manual sell override) then fuzzwork, then real.
    function getBuyUnitPrice(typeId) {
        const state = (typeof window.SimulationAPI.getState === 'function') ? window.SimulationAPI.getState() : null;
        const prices = state && state.prices ? state.prices : null;
        const record = prices && (prices instanceof Map ? prices.get(Number(typeId)) : prices[Number(typeId)]);
        const real = record ? (Number(record.real) || 0) : 0;
        if (real > 0) return real;
        const fuzz = record ? (Number(record.fuzzwork) || 0) : 0;
        if (fuzz > 0) return fuzz;
        return 0;
    }

    function getSellUnitPrice(typeId) {
        const state = (typeof window.SimulationAPI.getState === 'function') ? window.SimulationAPI.getState() : null;
        const prices = state && state.prices ? state.prices : null;
        const record = prices && (prices instanceof Map ? prices.get(Number(typeId)) : prices[Number(typeId)]);
        const sale = record ? (Number(record.sale) || 0) : 0;
        if (sale > 0) return sale;
        const fuzz = record ? (Number(record.fuzzwork) || 0) : 0;
        if (fuzz > 0) return fuzz;
        const real = record ? (Number(record.real) || 0) : 0;
        if (real > 0) return real;
        return 0;
    }

    function getBuyUnitPriceOrInf(typeId) {
        const p = getBuyUnitPrice(typeId);
        return p > 0 ? p : Number.POSITIVE_INFINITY;
    }

    function readChildren(node) {
        const kids = node && (node.sub_materials || node.subMaterials);
        return Array.isArray(kids) ? kids : [];
    }

    function readTypeId(node) {
        return Number(node?.type_id || node?.typeId) || 0;
    }

    function readQty(node) {
        const q = Number(node?.quantity ?? node?.qty ?? 0);
        return Number.isFinite(q) ? Math.max(0, Math.ceil(q)) : 0;
    }

    function readProducedPerCycle(node) {
        const p = Number(node?.produced_per_cycle ?? node?.producedPerCycle ?? 0);
        return Number.isFinite(p) ? Math.max(0, Math.ceil(p)) : 0;
    }

    // --- Global aggregated optimizer (handles shared children + cycle rounding economies of scale) ---
    // Build per-type recipes from the expanded materials_tree.
    // For a craftable typeId, a recipe is defined by produced_per_cycle and input quantities per *cycle*.
    const occurrencesByType = new Map();
    const nameByType = new Map();
    (function collectOccurrences(nodes) {
        (Array.isArray(nodes) ? nodes : []).forEach(node => {
            const typeId = readTypeId(node);
            if (typeId) {
                const typeName = node?.type_name || node?.typeName || '';
                if (typeName && !nameByType.has(typeId)) {
                    nameByType.set(typeId, typeName);
                }
            }

            const children = readChildren(node);
            if (typeId && children.length > 0) {
                if (!occurrencesByType.has(typeId)) {
                    occurrencesByType.set(typeId, []);
                }
                occurrencesByType.get(typeId).push(node);
            }

            if (children.length > 0) {
                collectOccurrences(children);
            }
        });
    })(tree);

    const recipes = new Map(); // typeId -> { producedPerCycle, inputsPerCycle: Map<childTypeId, perCycleQty> }
    occurrencesByType.forEach((nodes, typeId) => {
        // Choose an occurrence with the largest cycle count for stability.
        let best = null;
        let bestCycles = 0;
        nodes.forEach(n => {
            const ppc = readProducedPerCycle(n);
            const needed = readQty(n);
            if (!ppc || !needed) return;
            const cycles = Math.max(1, Math.ceil(needed / ppc));
            if (cycles >= bestCycles) {
                bestCycles = cycles;
                best = n;
            }
        });

        if (!best) return;
        const ppc = readProducedPerCycle(best);
        const needed = readQty(best);
        if (!ppc || !needed) return;
        const cycles = Math.max(1, Math.ceil(needed / ppc));

        const inputsPerCycle = new Map();
        readChildren(best).forEach(child => {
            const childTypeId = readTypeId(child);
            if (!childTypeId) return;
            const childQty = readQty(child);
            if (!childQty) return;
            inputsPerCycle.set(childTypeId, childQty / cycles);
        });
        recipes.set(typeId, { producedPerCycle: ppc, inputsPerCycle });
    });

    // Seed decisions from current switch states (keeps optimizer deterministic for the user).
    const decisions = new Map(); // typeId -> 'buy' | 'prod'
    document.querySelectorAll('#tab-tree input.mat-switch[data-type-id]').forEach(sw => {
        const id = Number(sw.getAttribute('data-type-id')) || 0;
        if (!id) return;
        if (sw.dataset.fixedMode === 'useless' || sw.dataset.userState === 'useless') return;
        decisions.set(id, sw.checked ? 'prod' : 'buy');
    });

    // Top-level requirements (materials needed for the final product).
    const rootDemand = new Map();
    tree.forEach(rootNode => {
        const id = readTypeId(rootNode);
        if (!id) return;
        if (productTypeId && id === productTypeId) return;
        const q = readQty(rootNode);
        if (!q) return;
        rootDemand.set(id, (rootDemand.get(id) || 0) + q);
    });

    // Build dependency graph parent -> child (only for craftables we have recipes for).
    const craftables = new Set(recipes.keys());
    const edges = new Map();
    const indegree = new Map();
    craftables.forEach(id => {
        edges.set(id, new Set());
        indegree.set(id, 0);
    });

    recipes.forEach((rec, parentId) => {
        rec.inputsPerCycle.forEach((_, childId) => {
            if (!craftables.has(parentId)) return;
            if (!edges.has(parentId)) edges.set(parentId, new Set());
            edges.get(parentId).add(childId);
            if (craftables.has(childId)) {
                indegree.set(childId, (indegree.get(childId) || 0) + 1);
            }
        });
    });

    // Kahn topo order: parents before children.
    const queue = [];
    indegree.forEach((deg, id) => {
        if (deg === 0) queue.push(id);
    });
    const topo = [];
    while (queue.length) {
        const id = queue.shift();
        topo.push(id);
        (edges.get(id) || new Set()).forEach(childId => {
            if (!craftables.has(childId)) return;
            const nextDeg = (indegree.get(childId) || 0) - 1;
            indegree.set(childId, nextDeg);
            if (nextDeg === 0) queue.push(childId);
        });
    }

    // Demand propagation in topo order so shared children aggregate before cycle rounding.
    function computeDemand(currentDecisions) {
        const demand = new Map(rootDemand);
        topo.forEach(typeId => {
            if (!craftables.has(typeId)) return;
            if ((currentDecisions.get(typeId) || 'prod') !== 'prod') return;
            const needed = demand.get(typeId) || 0;
            if (needed <= 0) return;
            const rec = recipes.get(typeId);
            if (!rec || !rec.producedPerCycle) return;
            const cycles = Math.max(1, Math.ceil(needed / rec.producedPerCycle));
            rec.inputsPerCycle.forEach((perCycleQty, childId) => {
                // Keep demand integer-safe; avoid float noise accumulation.
                const add = Math.max(0, Math.ceil((perCycleQty * cycles) - 1e-9));
                if (add <= 0) return;
                demand.set(childId, (demand.get(childId) || 0) + add);
            });
        });
        return demand;
    }

    // Compute best unit costs bottom-up for a given demand snapshot.
    function computeBestUnitCosts(demand, currentDecisions) {
        const bestUnitCost = new Map();
        const chosenMode = new Map();
        const reverseTopo = topo.slice().reverse();

        reverseTopo.forEach(typeId => {
            const needed = demand.get(typeId) || 0;
            if (!craftables.has(typeId) || needed <= 0) {
                return;
            }

            const buyUnit = getBuyUnitPriceOrInf(typeId);
            const buyTotal = buyUnit * needed;

            const rec = recipes.get(typeId);
            if (!rec || !rec.producedPerCycle) {
                bestUnitCost.set(typeId, buyUnit > 0 ? buyUnit : 0);
                chosenMode.set(typeId, 'buy');
                return;
            }

            const cycles = Math.max(1, Math.ceil(needed / rec.producedPerCycle));

            let inputsCost = 0;
            rec.inputsPerCycle.forEach((perCycleQty, childId) => {
                const childQtyTotal = Math.max(0, Math.ceil((perCycleQty * cycles) - 1e-9));
                if (childQtyTotal <= 0) return;
                const childIsCraftable = craftables.has(childId);
                const childUnit = childIsCraftable
                    ? (bestUnitCost.get(childId) ?? getBuyUnitPriceOrInf(childId))
                    : getBuyUnitPriceOrInf(childId);
                inputsCost += childUnit * childQtyTotal;
            });

            // Surplus value is informational only (it is excluded from profit),
            // so it must not make producing look cheaper than buying.
            const prodTotal = inputsCost;
            const prodUnit = needed > 0 ? (prodTotal / needed) : Number.POSITIVE_INFINITY;

            // Choose best mode for this demand snapshot.
            let mode;
            if (!Number.isFinite(prodTotal) && !Number.isFinite(buyTotal)) {
                mode = currentDecisions.get(typeId) || 'prod';
            } else {
                mode = (prodTotal <= buyTotal) ? 'prod' : 'buy';
            }
            chosenMode.set(typeId, mode);
            bestUnitCost.set(typeId, mode === 'prod' ? prodUnit : buyUnit);
        });

        // Keep existing decisions for types not in topo/demand.
        craftables.forEach(typeId => {
            if (!chosenMode.has(typeId)) {
                chosenMode.set(typeId, currentDecisions.get(typeId) || 'prod');
            }
        });

        return { bestUnitCost, chosenMode };
    }

    function computeCostsBreakdown(demand, currentDecisions) {
        const reverseTopo = topo.slice().reverse();
        const bestUnitCost = new Map();
        const chosenMode = new Map();
        const breakdown = new Map();

        reverseTopo.forEach(typeId => {
            const needed = demand.get(typeId) || 0;
            if (!craftables.has(typeId) || needed <= 0) {
                return;
            }

            const buyUnitRaw = getBuyUnitPrice(typeId);
            const buyUnit = getBuyUnitPriceOrInf(typeId);
            const buyTotal = buyUnit * needed;

            const rec = recipes.get(typeId);
            if (!rec || !rec.producedPerCycle) {
                chosenMode.set(typeId, Number.isFinite(buyTotal) ? 'buy' : (currentDecisions.get(typeId) || 'prod'));
                bestUnitCost.set(typeId, buyUnit);
                breakdown.set(typeId, {
                    typeId,
                    name: nameByType.get(typeId) || '',
                    needed,
                    buyUnit: buyUnitRaw,
                    buyTotal: Number.isFinite(buyTotal) ? buyTotal : null,
                    prodTotal: null,
                    prodUnit: null,
                    cycles: null,
                    produced: null,
                    surplus: null,
                    surplusCredit: null,
                    mode: chosenMode.get(typeId),
                });
                return;
            }

            const cycles = Math.max(1, Math.ceil(needed / rec.producedPerCycle));
            const produced = cycles * rec.producedPerCycle;
            const surplus = Math.max(0, produced - needed);

            let inputsCost = 0;
            rec.inputsPerCycle.forEach((perCycleQty, childId) => {
                const childQtyTotal = Math.max(0, Math.ceil((perCycleQty * cycles) - 1e-9));
                if (childQtyTotal <= 0) return;

                const childIsCraftable = craftables.has(childId);
                const childUnitCost = childIsCraftable
                    ? (bestUnitCost.get(childId) ?? getBuyUnitPriceOrInf(childId))
                    : getBuyUnitPriceOrInf(childId);
                inputsCost += childUnitCost * childQtyTotal;
            });

            const sellUnit = getSellUnitPrice(typeId);
            // Reported for information; not credited against production cost.
            const surplusCredit = (sellUnit > 0 ? sellUnit : 0) * surplus;
            const prodTotal = inputsCost;
            const prodUnit = needed > 0 ? (prodTotal / needed) : Number.POSITIVE_INFINITY;

            let mode;
            if (!Number.isFinite(prodTotal) && !Number.isFinite(buyTotal)) {
                mode = currentDecisions.get(typeId) || 'prod';
            } else {
                mode = (prodTotal <= buyTotal) ? 'prod' : 'buy';
            }

            chosenMode.set(typeId, mode);
            bestUnitCost.set(typeId, mode === 'prod' ? prodUnit : buyUnit);
            breakdown.set(typeId, {
                typeId,
                name: nameByType.get(typeId) || '',
                needed,
                buyUnit: buyUnitRaw,
                buyTotal: Number.isFinite(buyTotal) ? buyTotal : null,
                prodTotal: Number.isFinite(prodTotal) ? prodTotal : null,
                prodUnit: Number.isFinite(prodUnit) ? prodUnit : null,
                cycles,
                produced,
                surplus,
                surplusCredit: Number.isFinite(surplusCredit) ? surplusCredit : null,
                mode,
            });
        });

        return { breakdown, chosenMode, bestUnitCost };
    }

    // Iterate to stability: decisions influence demand (cycle rounding), which influences costs.
    let lastChangeCount = 0;
    for (let iter = 0; iter < 6; iter += 1) {
        const demand = computeDemand(decisions);
        const { chosenMode } = computeBestUnitCosts(demand, decisions);

        let changed = 0;
        chosenMode.forEach((mode, typeId) => {
            const prev = decisions.get(typeId) || 'prod';
            if (prev !== mode) {
                decisions.set(typeId, mode);
                changed += 1;
            }
        });
        lastChangeCount = changed;
        if (changed === 0) {
            break;
        }
    }

    const aggregateDecisions = decisions;

    // --- Margin-first refinement ---
    // The global optimizer above minimizes production cost per node.
    // The user expectation is: optimize for best displayed margin (profit / revenue).
    // We therefore evaluate the same model used by the financial tab (financial items + final sale).
    // and greedily flip switches when it improves margin.
    function computeDisplayedMarginSnapshot() {
        const api = window.SimulationAPI;
        if (!api || typeof api.getFinancialItems !== 'function' || typeof api.getPrice !== 'function') {
            return { margin: Number.NEGATIVE_INFINITY, profit: 0, revenue: 0, cost: 0, surplusRevenue: 0 };
        }

        const productTypeIdLocal = Number(CRAFT_BP.productTypeId) || 0;

        // Cost: sum of buy items (real>fuzzwork) from financial items.
        let costTotal = 0;
        const items = api.getFinancialItems() || [];
        items.forEach(item => {
            const typeId = Number(item.typeId ?? item.type_id) || 0;
            if (!typeId || (productTypeIdLocal && typeId === productTypeIdLocal)) return;
            const qty = Math.max(0, Math.ceil(Number(item.quantity ?? item.qty ?? 0))) || 0;
            if (!qty) return;
            const unit = api.getPrice(typeId, 'buy');
            const unitPrice = unit && typeof unit.value === 'number' ? unit.value : 0;
            if (unitPrice > 0) costTotal += unitPrice * qty;
        });

        // Revenue is the final product sale; surplus remains informational.
        let revenueTotal = 0;

        try {
            const finalRows = document.querySelectorAll('#financialItemsBody tr.final-product-row, #financialItemsBody tr#finalProductRow, #financialItemsBody tr[data-row-kind="final_product"]');
            if (finalRows.length > 0) {
                finalRows.forEach(finalRow => {
                    const finalQtyEl = finalRow ? finalRow.querySelector('[data-qty]') : null;
                    const rawFinalQty = finalQtyEl ? (finalQtyEl.getAttribute('data-qty') || finalQtyEl.dataset?.qty) : null;
                    const finalQty = Math.max(0, Math.ceil(Number(rawFinalQty))) || 0;
                    const rowTypeId = Number(finalRow.getAttribute('data-type-id')) || 0;
                    if (rowTypeId && finalQty > 0) {
                        const unit = api.getPrice(rowTypeId, 'sale');
                        const unitPrice = unit && typeof unit.value === 'number' ? unit.value : 0;
                        if (unitPrice > 0) {
                            revenueTotal += unitPrice * finalQty;
                        }
                    }
                });
            } else if (productTypeIdLocal) {
                const unit = api.getPrice(productTypeIdLocal, 'sale');
                const unitPrice = unit && typeof unit.value === 'number' ? unit.value : 0;
                if (unitPrice > 0) {
                    revenueTotal += unitPrice;
                }
            }
        } catch (e) {
            // ignore
        }

        let surplusRevenue = 0;
        try {
            const cycles = (typeof api.getProductionCycles === 'function') ? (api.getProductionCycles() || []) : [];
            if (Array.isArray(cycles) && cycles.length) {
                cycles.forEach(entry => {
                    const typeId = Number(entry.typeId || entry.type_id || 0) || 0;
                    const surplusQty = Number(entry.surplus) || 0;
                    if (!typeId || surplusQty <= 0) return;
                    if (productTypeIdLocal && typeId === productTypeIdLocal) return;
                    const unit = api.getPrice(typeId, 'sale');
                    const unitPrice = unit && typeof unit.value === 'number' ? unit.value : 0;
                    if (unitPrice > 0) {
                        surplusRevenue += unitPrice * surplusQty;
                    }
                });
            }
        } catch (e) {
            // ignore
        }

        const profit = revenueTotal - costTotal;
        const margin = revenueTotal > 0 ? (profit / revenueTotal) : Number.NEGATIVE_INFINITY;
        return { margin, profit, revenue: revenueTotal, cost: costTotal, surplusRevenue };
    }

    // Apply current decisions into SimulationAPI so evaluation uses the right state.
    if (window.SimulationAPI && typeof window.SimulationAPI.setSwitchState === 'function') {
        aggregateDecisions.forEach((mode, typeId) => {
            window.SimulationAPI.setSwitchState(typeId, mode);
        });
    }

    // Greedy improvement: flip one switch at a time if it increases margin.
    // Keep iterations small to avoid UI freezes on large trees.
    try {
        const api = window.SimulationAPI;
        if (api && typeof api.setSwitchState === 'function' && typeof api.getSwitchState === 'function') {
            const candidates = Array.from(aggregateDecisions.keys());
            let best = computeDisplayedMarginSnapshot();
            const epsilon = 1e-9;

            for (let iter = 0; iter < 3; iter += 1) {
                let bestType = null;
                let bestNewState = null;
                let bestNew = null;
                let bestGain = 0;

                candidates.forEach(typeId => {
                    const current = api.getSwitchState(typeId) || (aggregateDecisions.get(typeId) || 'prod');
                    if (current !== 'buy' && current !== 'prod') return;
                    const trial = current === 'buy' ? 'prod' : 'buy';

                    api.setSwitchState(typeId, trial);
                    const snap = computeDisplayedMarginSnapshot();
                    const gain = snap.margin - best.margin;
                    api.setSwitchState(typeId, current);

                    if (gain > bestGain + epsilon) {
                        bestGain = gain;
                        bestType = typeId;
                        bestNewState = trial;
                        bestNew = snap;
                    }
                });

                if (!bestType || !bestNewState || !bestNew || bestGain <= epsilon) {
                    break;
                }

                api.setSwitchState(bestType, bestNewState);
                aggregateDecisions.set(bestType, bestNewState);
                best = bestNew;
            }
        }
    } catch (e) {
        console.warn('[IndyHub] Margin-first refinement failed', e);
    }

    // --- Debug dump (console) ---
    // Provides buy/prod totals per item so the user can paste the full dataset.
    try {
        const finalDemand = computeDemand(aggregateDecisions);
        const { breakdown } = computeCostsBreakdown(finalDemand, aggregateDecisions);

        const demandIds = Array.from(finalDemand.keys()).map(Number).filter(Boolean);
        demandIds.sort((a, b) => a - b);

        const rows = demandIds.map(typeId => {
            const needed = finalDemand.get(typeId) || 0;
            const buyUnitRaw = getBuyUnitPrice(typeId);
            const buyTotal = buyUnitRaw > 0 ? (buyUnitRaw * needed) : null;
            const craftRow = breakdown.get(typeId);

            return {
                typeId,
                name: craftRow?.name || nameByType.get(typeId) || '',
                needed,
                buyUnit: buyUnitRaw || null,
                buyTotal,
                prodTotal: craftRow?.prodTotal ?? null,
                prodUnit: craftRow?.prodUnit ?? null,
                cycles: craftRow?.cycles ?? null,
                produced: craftRow?.produced ?? null,
                surplus: craftRow?.surplus ?? null,
                surplusCredit: craftRow?.surplusCredit ?? null,
                mode: aggregateDecisions.get(typeId) || craftRow?.mode || null,
            };
        });

        // Persist the full dataset for copy/paste.
        window.__IndyHubOptimizeDebug = {
            productTypeId,
            generatedAt: new Date().toISOString(),
            rows,
        };

        const json = JSON.stringify(rows);
        window.__IndyHubOptimizeDebugJson = json;

        console.groupCollapsed('[IndyHub] Optimize debug: buy/prod costs per item');
        console.log('productTypeId', productTypeId);
        console.log('unique items in demand', rows.length);
        console.log('Export JSON (fallback): window.__IndyHubOptimizeDebugJson');
        console.table(rows);
        console.groupEnd();

        // Try to put the full JSON into the clipboard automatically.
        // This avoids relying on DevTools-specific copy() helpers.
        try {
            if (navigator && navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
                await navigator.clipboard.writeText(json);
                if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
                    window.CraftBP.pushStatus(__('Optimizer debug JSON copied to clipboard'), 'success');
                }
            } else {
                // Fallback: prompt with the full JSON for manual copy.
                window.prompt('Copy optimizer debug JSON:', json);
                if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
                    window.CraftBP.pushStatus(__('Optimizer debug JSON ready to copy (prompt opened)'), 'info');
                }
            }
        } catch (err) {
            // Clipboard can be blocked by browser permissions; fall back to prompt.
            window.prompt('Copy optimizer debug JSON:', json);
            if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
                window.CraftBP.pushStatus(__('Clipboard blocked: debug JSON shown in prompt'), 'warning');
            }
        }
    } catch (e) {
        // Debug should never break optimization.
        console.warn('[IndyHub] Optimize debug failed', e);
    }

    // Apply decisions to switches.
    const applied = { buy: 0, prod: 0 };
    aggregateDecisions.forEach((mode, typeId) => {
        const switches = document.querySelectorAll(`input.mat-switch[data-type-id="${typeId}"]`);
        if (!switches || switches.length === 0) return;
        switches.forEach(switchEl => {
            if (switchEl.dataset.fixedMode === 'useless') return;
            switchEl.dataset.userState = mode;
            switchEl.checked = mode !== 'buy';
        });
        applied[mode] += 1;
    });

    refreshTreeSwitchHierarchy();
    if (window.SimulationAPI && typeof window.SimulationAPI.refreshFromDom === 'function') {
        window.SimulationAPI.refreshFromDom();
    }
    saveBuyCraftStateToStorage();
    refreshTabsAfterStateChange({ forceNeeded: true });
    if (typeof recalcFinancials === 'function') {
        recalcFinancials();
    }

    if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
        const msg = __(`Optimized: ${applied.prod} prod, ${applied.buy} buy`);
        window.CraftBP.pushStatus(msg, lastChangeCount === 0 ? 'info' : 'success');
    }
}

/**
 * Collect current buy/craft decisions from the tree
 */
function getCurrentBuyCraftDecisions() {
    const buyDecisions = new Set();

    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        return [];
    }

    // Only persist explicit, user-controlled BUY decisions.
    treeTab.querySelectorAll('input.mat-switch[data-type-id]').forEach((switchEl) => {
        if (switchEl.dataset.fixedMode === 'useless' || switchEl.dataset.userState === 'useless') {
            return;
        }
        if (switchEl.dataset.lockedByParent === 'true' && switchEl.disabled) {
            return;
        }
        const typeId = Number(switchEl.getAttribute('data-type-id')) || 0;
        if (!typeId) {
            return;
        }
        if (!switchEl.checked) {
            buyDecisions.add(typeId);
        }
    });

    return Array.from(buyDecisions).sort((left, right) => left - right);
}

/**
 * Update blueprint configurations based on buy/craft decisions
 * DISABLED - Now handled by template logic to prevent page reloads
 */
function updateBuyCraftDecisions() {
    // DISABLED - This function used to reload the page on every switch change
    // Now the template handles switch changes with immediate visual updates
    // and deferred URL/database updates when changing tabs
    craftBPDebugLog('updateBuyCraftDecisions: Disabled - handled by template logic');
}

/**
 * Restore buy/craft switch states from URL parameters
 */
function restoreBuyCraftStateFromURL() {
    const urlParams = new URLSearchParams(window.location.search);
    const buyList = urlParams.get('buy');
    const parsedFromUrl = buyList
        ? buyList.split(',').map((id) => Number(String(id).trim()) || 0).filter((id) => id > 0)
        : [];
    const sourceTypeIds = parsedFromUrl.length > 0 ? parsedFromUrl : loadBuyCraftStateFromStorage();

    if (sourceTypeIds.length > 0) {
        craftBPDebugLog('Restoring buy decisions', {
            fromUrl: parsedFromUrl.length > 0,
            count: sourceTypeIds.length,
        });
        applyBuyCraftStateToTree(sourceTypeIds);
        saveBuyCraftStateToStorage();
    }
}

/**
 * Update the label next to a switch based on its state
 */
function updateSwitchLabel(switchEl) {
    const group = switchEl.closest('.mat-switch-group');
    if (!group) {
        return;
    }
    const label = group.querySelector('.mode-label');
    if (!label) {
        return;
    }

    label.className = 'mode-label badge px-2 py-1 fw-bold';

    const isLockedByParent = switchEl.dataset.lockedByParent === 'true' && switchEl.disabled;

    if (switchEl.dataset.fixedMode === 'useless' || switchEl.dataset.userState === 'useless') {
        label.textContent = __('Useless');
        label.classList.add('bg-secondary', 'text-white');
        label.removeAttribute('title');
        return;
    }

    if (isLockedByParent) {
        label.textContent = __('Parent Buy');
        label.classList.add('bg-secondary', 'text-white');
        label.setAttribute('title', __('Inherited mode: a parent is set to Buy'));
        return;
    }

    if (switchEl.checked) {
        label.textContent = __('Prod');
        label.classList.add('bg-success', 'text-white');
    } else {
        label.textContent = __('Buy');
        label.classList.add('bg-danger', 'text-white');
    }

    label.removeAttribute('title');
}

/**
 * Initialize collapse/expand handlers for sub-levels
 */
function initializeCollapseHandlers() {
    document.querySelectorAll('.toggle-subtree').forEach(function(btn) {
        btn.addEventListener('click', function() {
            var targetId = btn.getAttribute('data-target');
            var subtree = document.getElementById(targetId);
            var icon = btn.querySelector('i');
            if (subtree) {
                var expanded = btn.getAttribute('aria-expanded') === 'true';
                subtree.classList.toggle('show', !expanded);
                btn.setAttribute('aria-expanded', !expanded);
                if (!expanded) {
                    icon.classList.remove('fa-chevron-right');
                    icon.classList.add('fa-chevron-down');
                } else {
                    icon.classList.remove('fa-chevron-down');
                    icon.classList.add('fa-chevron-right');
                }
            }
        });
    });

    const treeTab = document.getElementById('tab-tree');
    if (treeTab && !treeTab.dataset.summaryIconsInitialized) {
        treeTab.dataset.summaryIconsInitialized = 'true';
        treeTab.addEventListener('toggle', function(event) {
            if (event.target && event.target.tagName === 'DETAILS') {
                updateDetailsCaret(event.target);
            }
        });
        refreshTreeSummaryIcons();
    }

    const expandBtn = document.getElementById('expand-tree');
    if (expandBtn) {
        expandBtn.addEventListener('click', function() {
            expandAllTreeNodes();
        });
    }

    const collapseBtn = document.getElementById('collapse-tree');
    if (collapseBtn) {
        collapseBtn.addEventListener('click', function() {
            collapseAllTreeNodes();
        });
    }

    const setProdBtn = document.getElementById('set-tree-prod');
    if (setProdBtn) {
        setProdBtn.addEventListener('click', function() {
            setTreeModeForAll('prod');
        });
    }

    const setBuyBtn = document.getElementById('set-tree-buy');
    if (setBuyBtn) {
        setBuyBtn.addEventListener('click', function() {
            setTreeModeForAll('buy');
        });
    }

    const optimizeBtn = document.getElementById('optimize-profit');
    if (optimizeBtn) {
        optimizeBtn.addEventListener('click', function() {
            optimizeProfitabilityConfig();
        });
    }
}

/**
 * Initialize financial calculations
 */
function initializeFinancialCalculations() {
    // On change recalc (use real-price and sale-price-unit)
    const recalcInputs = Array.from(document.querySelectorAll('.real-price, .sale-price-unit'));
    recalcInputs.forEach(inp => {
        attachPriceInputListener(inp);

        if (inp.dataset.userModified === 'true') {
            updatePriceInputManualState(inp, true);
        }
    });
    document.querySelectorAll('.fuzzwork-price').forEach((input) => {
        bindCraftPriceInputFormatting(input);
    });

    const recalcNowBtn = document.getElementById('recalcNowBtn');
    if (recalcNowBtn) {
        recalcNowBtn.addEventListener('click', () => {
            recalcNowBtn.classList.add('pulse');
            window.CraftBP.refreshFinancials();
            window.setTimeout(() => recalcNowBtn.classList.remove('pulse'), 600);
        });
    }

    // Batch fetch Fuzzwork prices for display (fuzzwork-price and sale-price-unit), only include valid positive type IDs
    const fetchInputs = Array.from(document.querySelectorAll('input.fuzzwork-price[data-type-id], input.sale-price-unit[data-type-id]'))
        .filter(inp => {
            const id = parseInt(inp.getAttribute('data-type-id'), 10);
            return id > 0;
        });
    let typeIds = fetchInputs.map(inp => inp.getAttribute('data-type-id')).filter(Boolean);

    // Also fetch prices for *all* typeIds in the production tree so:
    // - optimizer can always compare buy vs prod
    // - surplus valuation can price any produced surplus item
    const treeTypeIds = [];
    try {
        const tree = window.BLUEPRINT_DATA?.materials_tree;
        const seen = new Set();
        const walk = (nodes) => {
            (Array.isArray(nodes) ? nodes : []).forEach(node => {
                const tid = String(Number(node?.type_id || node?.typeId || 0) || '').trim();
                if (tid && tid !== '0' && !seen.has(tid)) {
                    seen.add(tid);
                    treeTypeIds.push(tid);
                }
                const kids = node && (node.sub_materials || node.subMaterials);
                if (Array.isArray(kids) && kids.length) {
                    walk(kids);
                }
            });
        };
        walk(tree);
    } catch (e) {
        // ignore
    }

    // Include all basket product type_ids
    const basketProducts = typeof getBasketProducts === 'function' ? getBasketProducts() : [];
    basketProducts.forEach(p => {
        const pid = String(Number(p.product_type_id || p.type_id || 0) || '').trim();
        if (pid && pid !== '0' && !typeIds.includes(pid)) {
            typeIds.push(pid);
        }
    });

    if (CRAFT_BP.productTypeId && !typeIds.includes(String(CRAFT_BP.productTypeId))) {
        typeIds.push(String(CRAFT_BP.productTypeId));
    }
    typeIds = [...new Set([...typeIds, ...treeTypeIds])];

    function stashExtraFuzzworkPrices(prices) {
        if (!window.SimulationAPI || typeof window.SimulationAPI.setPrice !== 'function') {
            return;
        }
        treeTypeIds.forEach(tid => {
            const raw = prices[tid] ?? prices[String(parseInt(tid, 10))];
            const price = raw != null ? (parseFloat(raw) || 0) : 0;
            if (price > 0) {
                window.SimulationAPI.setPrice(tid, 'fuzzwork', price);
            }
        });
    }

    fetchAllPrices(typeIds).then(prices => {
        populatePrices(fetchInputs, prices);
        stashExtraFuzzworkPrices(prices);
        recalcFinancials();
    });

    // Ensure the Financial tab list ordering matches the dashboard ordering on first load.
    // We intentionally do NOT call refreshTabsAfterStateChange() here, because that would
    // re-render the dashboard Materials pane.
    try {
        if (typeof updateFinancialTabFromState === 'function') {
            updateFinancialTabFromState();
        }
    } catch (e) {
        // ignore
    }

    // Bind Load Fuzzwork Prices button
    const loadBtn = document.getElementById('loadFuzzworkBtn');
    if (loadBtn) {
        loadBtn.addEventListener('click', function() {
            fetchAllPrices(typeIds).then(prices => {
                populatePrices(fetchInputs, prices);
                stashExtraFuzzworkPrices(prices);
                recalcFinancials();
            });
        });
    }

    const calculateIndustryFeesBtn = document.getElementById('calculateIndustryFeesBtn');
    if (calculateIndustryFeesBtn) {
        calculateIndustryFeesBtn.addEventListener('click', () => {
            ensureIndustryFeeEstimateUpToDate({ force: true }).catch((error) => {
                console.error('[CraftBP] Industry fee calculation failed', error);
            });
        });
    }
    syncIndustryFeeManualControls();

    // Load the fee estimate when the Buy tab is first shown. Called without
    // `force` on purpose: ensureIndustryFeeEstimateUpToDate already dedupes an
    // in-flight request, short-circuits when the estimate matches the current
    // signature, throttles retries after an error, and no-ops entirely when
    // fees are disabled or there are no jobs. So this is idempotent across
    // repeated tab switches and needs no flag of its own. It also calls
    // recalcFinancials() itself, so do not wrap it in one.
    const buyTabButton = document.getElementById('buy-tab-btn');
    if (buyTabButton) {
        buyTabButton.addEventListener('shown.bs.tab', () => {
            if (typeof ensureIndustryFeeEstimateUpToDate === 'function') {
                ensureIndustryFeeEstimateUpToDate();
            }
            if (typeof window.revalidateMaterialsSourceBay === 'function') {
                window.revalidateMaterialsSourceBay();
            }
        });
    }

    const resetBtn = document.getElementById('resetManualPricesBtn');
    if (resetBtn) {
        resetBtn.addEventListener('click', () => {
            const priceInputs = document.querySelectorAll('.real-price[data-type-id], .sale-price-unit[data-type-id]');
            priceInputs.forEach(input => {
                const tid = input.getAttribute('data-type-id');
                if (input.classList.contains('sale-price-unit')) {
                    const fuzzInp = document.querySelector(`.fuzzwork-price[data-type-id="${tid}"]`);
                    setCraftPriceInputValue(input, getCraftPriceInputValue(fuzzInp));
                    updatePriceInputManualState(input, false);

                    if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function' && tid) {
                        window.SimulationAPI.setPrice(tid, 'sale', getCraftPriceInputValue(input));
                    }
                } else {
                    // Real price resets to 0; calculations fall back to fuzzwork.
                    setCraftPriceInputValue(input, 0);
                    updatePriceInputManualState(input, false);

                    if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function' && tid) {
                        window.SimulationAPI.setPrice(tid, 'real', 0);
                    }
                }
            });

            recalcFinancials();
            if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
                window.CraftBP.pushStatus(__('Manual overrides reset'), 'info');
            }
        });
    }

    // Initialize purchase list computation
    const computeButton = document.getElementById('compute-needed');
    if (computeButton) {
        computeButton.addEventListener('click', async () => {
            const sourceMode = document.getElementById('materialsSourceMode')?.value || 'manual';
            const ownedInput = document.getElementById('ownedMaterialsInput');
            if (sourceMode === 'designated_bay' && ownedInput?.dataset.sourceLoaded !== 'validated') {
                if (typeof window.revalidateMaterialsSourceBay === 'function') {
                    await window.revalidateMaterialsSourceBay();
                }
            }
            if (sourceMode === 'designated_bay' && ownedInput?.dataset.sourceLoaded !== 'validated') {
                const message = __('A designated materials bay is selected, but refreshed and access-validated asset data is not available yet. Choose Manual text input or refresh the bay before computing.');
                window.CraftBP?.pushStatus?.(message, 'warning');
                document.getElementById('materialsSourceStatus')?.replaceChildren(document.createTextNode(message));
                return;
            }
            CRAFT_COMPUTED_NEEDED_ROWS = null;
            invalidateOwnedAllocation();
            refreshTabsAfterStateChange({ forceNeeded: true });
            if (!document.getElementById('tab-needed')) {
                // refreshTabsAfterStateChange only recomputes the shopping list
                // through updateNeededTabFromState, which needs that container.
                computeNeededPurchases();
            }
        });
    }
    const ownedMaterialsInput = document.getElementById('ownedMaterialsInput');
    if (ownedMaterialsInput && ownedMaterialsInput.dataset.financialBound !== 'true') {
        // Owned stock now feeds the Plan tree, planner rows, shopping list and
        // BPC deficits, so a paste has to refresh all of them - debounced, since
        // the list can be long.
        let ownedRefreshTimer = null;
        const handleOwnedInputChange = () => {
            if (ownedRefreshTimer) {
                window.clearTimeout(ownedRefreshTimer);
            }
            ownedRefreshTimer = window.setTimeout(() => {
                ownedRefreshTimer = null;
                CRAFT_COMPUTED_NEEDED_ROWS = null;
                refreshTabsAfterStateChange({ forceNeeded: true });
            }, 300);
        };
        ownedMaterialsInput.addEventListener('input', handleOwnedInputChange);
        ownedMaterialsInput.addEventListener('change', handleOwnedInputChange);
        ownedMaterialsInput.dataset.financialBound = 'true';
    }

    // Initialize Configure tab change handlers (ME/TE/BP usage/build environment)
    initializeMETEHandlers();
    initializeBuildEnvironmentSystemSync();
    initializeIndustryFeeSystemIdPrefill();
}

/**
 * Initialize Configure tab change handlers
 */
function initializeMETEHandlers() {
    // Flag to track pending Configure changes
    window.craftBPFlags = window.craftBPFlags || {};
    window.craftBPFlags.hasPendingMETEChanges = false;

    // Restore Configure settings from localStorage on page load
    restoreMETEFromLocalStorage(getScopedCraftStorageKey('craft_bp_config'));
    updateBuildEnvironmentSummary();

    function saveMETEToLocalStorage() {
        const config = getCurrentMETEConfig();
        try {
            const storageKey = getScopedCraftStorageKey('craft_bp_config');
            localStorage.setItem(storageKey, JSON.stringify(config));
            craftBPDebugLog('Configure settings saved to localStorage');
        } catch (error) {
            console.error('Error saving to localStorage:', error);
        }
    }

    let bpcCoverageRefreshTimer = null;

    function scheduleLiveBpcCoverageRefresh() {
        if (bpcCoverageRefreshTimer) {
            window.clearTimeout(bpcCoverageRefreshTimer);
        }
        bpcCoverageRefreshTimer = window.setTimeout(() => {
            bpcCoverageRefreshTimer = null;
            refreshTabsAfterStateChange({ forceNeeded: true, keepComputedNeeded: true });
        }, 80);
    }

    function shouldRefreshLiveBpcCoverage(changedInput, eventType = '') {
        if (!changedInput || typeof changedInput.matches !== 'function') {
            return false;
        }

        // "Use this BP" directly changes owned BPC coverage and deficits.
        if (changedInput.matches('#configure-pane input.bp-use-input[data-blueprint-type-id]')) {
            return true;
        }

        // Runs changes can affect required BPC runs; refresh on committed changes only.
        if (changedInput.id === 'runsInput') {
            return eventType === 'change';
        }

        return false;
    }

    function shouldRefreshLiveMaterialsFromPayload(changedInput, eventType = '') {
        if (!changedInput || typeof changedInput.matches !== 'function') {
            return false;
        }

        // ME/TE edits affect mineral quantities for production chains.
        if (
            changedInput.matches('#configure-pane input[name^="me_"]')
            || changedInput.matches('#configure-pane input[name^="te_"]')
        ) {
            return true;
        }

        // Toggling "Use this BP" changes whether that blueprint ME/TE applies.
        if (changedInput.matches('#configure-pane input.bp-use-input[data-blueprint-type-id]')) {
            return true;
        }

        // Runs changes should refresh quantities once committed.
        if (changedInput.id === 'runsInput') {
            return eventType === 'change';
        }

        return false;
    }

    function markMETEChanges(eventOrInput = null) {
        const changedInput = eventOrInput && eventOrInput.target ? eventOrInput.target : eventOrInput;
        const eventType = eventOrInput && typeof eventOrInput.type === 'string'
            ? eventOrInput.type
            : '';

        // Save to localStorage immediately
        saveMETEToLocalStorage();

        if (!window.craftBPFlags.hasPendingMETEChanges) {
            window.craftBPFlags.hasPendingMETEChanges = true;
            craftBPDebugLog('Configure changes detected - will apply on tab change');

            // Visual feedback: add a subtle indicator that changes are pending
            const configTab = document.querySelector('#configure-tab-btn');
            if (configTab && !configTab.querySelector('.pending-changes-indicator')) {
                const indicator = document.createElement('span');
                indicator.className = 'pending-changes-indicator badge bg-warning text-dark ms-2';
                indicator.textContent = '*';
                indicator.title = __('Changes will apply when switching tabs');
                configTab.appendChild(indicator);
            }
        }
        updateBuildEnvironmentSummary();

        if (shouldRefreshLiveBpcCoverage(changedInput, eventType)) {
            scheduleLiveBpcCoverageRefresh();
        }
        if (shouldRefreshLiveMaterialsFromPayload(changedInput, eventType)) {
            scheduleLiveCraftPayloadRefresh(eventType || 'input');
        }
    }

    // Listen to Configure inputs (ME/TE + Use BP + build environment) and schedule apply on tab change.
    const configureInputs = document.querySelectorAll(
        '#configure-pane input[name^="me_"], #configure-pane input[name^="te_"], #configure-pane input.bp-use-input[data-blueprint-type-id], #configure-pane [data-build-env-input="1"], #configure-pane [data-industry-fee-input="1"]'
    );
    craftBPDebugLog(`Found ${configureInputs.length} Configure inputs to monitor for changes`);

    configureInputs.forEach(input => {
        input.addEventListener('input', markMETEChanges);
        input.addEventListener('change', markMETEChanges);
        if (input.matches('input.bp-use-input[data-blueprint-type-id]')) {
            input.addEventListener('change', function(event) {
                if (event && event.isTrusted) {
                    input.dataset.userExplicitlyUnchecked = input.checked ? 'false' : 'true';
                }
            });
        }
        craftBPDebugLog(`Added listeners to ${input.name} input`);
    });

    // Also listen to main runs input change
    const runsInput = document.getElementById('runsInput');
    if (runsInput) {
        runsInput.addEventListener('input', markMETEChanges);
        runsInput.addEventListener('change', markMETEChanges);
        craftBPDebugLog('Added listeners to runs input');
    }

    // Listen to tab changes to apply pending ME/TE changes
    const tabButtons = document.querySelectorAll('#craftMainTabs button[data-bs-toggle="tab"]');
    tabButtons.forEach(button => {
        button.addEventListener('shown.bs.tab', function(event) {
            const targetTab = event.target.getAttribute('data-tab-name');
            craftBPDebugLog(`Tab switched to: ${targetTab}`);

            syncBasketVisibilityWithActiveTab(targetTab);

            if (targetTab === 'schedule' && buildScheduleData && typeof renderGanttChart === 'function') {
                renderGanttChart(buildScheduleData);
            }

            // If we're leaving the Configure tab and have pending changes, apply them
            if (targetTab !== 'configure' && window.craftBPFlags?.hasPendingMETEChanges) {
                window.craftBPFlags.switchingToTab = targetTab;
                craftBPDebugLog('Applying pending Configure changes...');
                applyPendingMETEChanges();
            }
        });
    });
    craftBPDebugLog(`Added tab change listeners to ${tabButtons.length} tabs`);
}

/**
 * Restore ME/TE configuration from localStorage
 */
function parseUseBlueprintIdsFromUrl() {
    const ids = new Set();
    try {
        const params = new URLSearchParams(window.location.search || '');
        const packed = String(params.get('use_bp') || '').trim();
        if (packed) {
            packed.split(',').forEach((raw) => {
                const id = Number(String(raw || '').trim()) || 0;
                if (id > 0) {
                    ids.add(id);
                }
            });
        }
    } catch (e) {
        // ignore
    }
    return ids;
}

function parseBuildEnvironmentFromUrl() {
    const parsed = { hasAny: false };

    try {
        const params = new URLSearchParams(window.location.search || '');
        parsed.hasAny = (
            params.has('build_system')
            || params.has('build_system_id')
            || params.has('build_system_index')
            || params.has('build_structure')
            || params.has('build_structure_id')
            || params.has('build_rigs')
        );
        if (!parsed.hasAny) {
            return parsed;
        }

        if (params.has('build_system')) {
            parsed.system = String(params.get('build_system') || '').trim().slice(0, 64);
        }
        if (params.has('build_system_id')) {
            const raw = Number(params.get('build_system_id') || 0);
            if (Number.isFinite(raw) && raw > 0) {
                parsed.systemId = Math.floor(raw);
            }
        }
        if (params.has('build_system_index')) {
            const raw = Number(params.get('build_system_index') || 0);
            if (Number.isFinite(raw)) {
                parsed.systemIndex = Math.max(0, Math.min(raw, 100));
            }
        }
        if (params.has('build_structure')) {
            const structure = String(params.get('build_structure') || '').trim().toLowerCase();
            parsed.structureType = structure || 'none';
        }
        if (params.has('build_structure_id')) {
            const raw = Number(params.get('build_structure_id') || 0);
            if (Number.isFinite(raw) && raw > 0) {
                parsed.structureId = Math.floor(raw);
            }
        }
        if (params.has('build_rigs')) {
            parsed.rigKeys = [];
            const packed = String(params.get('build_rigs') || '').trim();
            if (packed) {
                const seen = new Set();
                packed.split(',').forEach((raw) => {
                    const key = String(raw || '').trim().toLowerCase();
                    if (!key || seen.has(key)) {
                        return;
                    }
                    seen.add(key);
                    parsed.rigKeys.push(key);
                });
            }
        }
    } catch (e) {
        // ignore
    }

    return parsed;
}

function applyBuildEnvironmentToDom(environment) {
    if (!environment || typeof environment !== 'object') {
        return;
    }

    const systemInput = document.getElementById('buildSystemInput');
    if (systemInput && typeof environment.system === 'string') {
        systemInput.value = environment.system;
    }

    const systemIdInput = document.getElementById('buildSystemIdInput');
    if (systemIdInput && environment.systemId !== undefined && environment.systemId !== null && environment.systemId !== '') {
        const numeric = Number(environment.systemId);
        if (Number.isFinite(numeric) && numeric > 0) {
            systemIdInput.value = String(Math.floor(numeric));
        }
    }

    const systemIndexInput = document.getElementById('buildSystemIndexInput');
    if (systemIndexInput && environment.systemIndex !== undefined && environment.systemIndex !== null && environment.systemIndex !== '') {
        const numeric = Number(environment.systemIndex);
        if (Number.isFinite(numeric)) {
            systemIndexInput.value = String(Math.max(0, Math.min(numeric, 100)));
        }
    }

    const structureSelect = document.getElementById('buildStructureSelect');
    const structureIdInput = document.getElementById('buildStructureIdInput');
    if (structureSelect) {
        const requestedStructureId = Number(environment.structureId) || 0;
        const requestedStructureType = String(environment.structureType || '').trim().toLowerCase();
        let option = null;
        if (requestedStructureId > 0) {
            option = Array.from(structureSelect.options || []).find((opt) => {
                return (Number(opt.getAttribute('data-structure-id')) || 0) === requestedStructureId;
            });
        }
        if (!option && requestedStructureType) {
            option = Array.from(structureSelect.options || []).find((opt) => {
                const typeKey = String(opt.getAttribute('data-structure-type') || opt.value || '').trim().toLowerCase();
                return typeKey === requestedStructureType;
            });
        }
        structureSelect.value = option ? option.value : 'none';
        if (structureIdInput) {
            structureIdInput.value = requestedStructureId > 0 ? String(requestedStructureId) : '';
        }
    }

    if (Array.isArray(environment.rigKeys)) {
        const activeKeys = new Set(
            environment.rigKeys
                .map((key) => String(key || '').trim().toLowerCase())
                .filter(Boolean)
        );
        document.querySelectorAll('#configure-pane .build-rig-input[data-rig-key]').forEach((input) => {
            const key = String(input.getAttribute('data-rig-key') || '').trim().toLowerCase();
            input.checked = activeKeys.has(key);
        });
    }
}

function getBuildEnvironmentFromDom() {
    const structureSelect = document.getElementById('buildStructureSelect');
    const selectedStructureOption = structureSelect
        ? structureSelect.options[structureSelect.selectedIndex]
        : null;
    const structureType = selectedStructureOption
        ? String(selectedStructureOption.getAttribute('data-structure-type') || selectedStructureOption.value || 'none').trim().toLowerCase()
        : (
            structureSelect
                ? String(structureSelect.value || 'none').trim().toLowerCase()
                : 'none'
        );
    const structureIdInput = document.getElementById('buildStructureIdInput');
    const structureId = selectedStructureOption
        ? (Number(selectedStructureOption.getAttribute('data-structure-id')) || 0)
        : 0;
    const fallbackStructureId = Number(structureIdInput ? structureIdInput.value : 0) || 0;
    const structureBonus = selectedStructureOption
        ? (Number(selectedStructureOption.getAttribute('data-material-bonus') || 0) || 0)
        : 0;

    const rigKeys = [];
    let rigBonus = 0;
    document.querySelectorAll('#configure-pane .build-rig-input[data-rig-key]').forEach((input) => {
        if (!input.checked) {
            return;
        }
        const key = String(input.getAttribute('data-rig-key') || '').trim().toLowerCase();
        if (key) {
            rigKeys.push(key);
        }
        const bonus = Number(input.getAttribute('data-material-bonus') || 0) || 0;
        if (bonus > rigBonus) {
            rigBonus = bonus;
        }
    });

    const systemInput = document.getElementById('buildSystemInput');
    const systemIdInput = document.getElementById('buildSystemIdInput');
    const systemIndexInput = document.getElementById('buildSystemIndexInput');
    const rawSystemId = Number(systemIdInput ? systemIdInput.value : 0);
    const rawSystemIndex = Number(systemIndexInput ? systemIndexInput.value : 0);
    const systemId = Number.isFinite(rawSystemId) && rawSystemId > 0
        ? Math.floor(rawSystemId)
        : 0;
    const systemIndex = Number.isFinite(rawSystemIndex)
        ? Math.max(0, Math.min(rawSystemIndex, 100))
        : 0;
    const effectiveBonus = 1 - ((1 - structureBonus) * (1 - rigBonus));

    return {
        system: String(systemInput ? systemInput.value : '').trim().slice(0, 64),
        systemId,
        systemIndex,
        structureType: structureType || 'none',
        structureId: structureId > 0 ? structureId : (fallbackStructureId > 0 ? fallbackStructureId : 0),
        structureMaterialBonus: Math.max(0, structureBonus),
        rigKeys: Array.from(new Set(rigKeys)),
        rigMaterialBonus: Math.max(0, rigBonus),
        effectiveMaterialBonus: Math.max(0, effectiveBonus),
    };
}

function updateBuildEnvironmentSummary() {
    const environment = getBuildEnvironmentFromDom();
    const structureEl = document.getElementById('buildStructureBonusValue');
    const rigEl = document.getElementById('buildRigBonusValue');
    const effectiveEl = document.getElementById('buildEffectiveMaterialBonusValue');

    if (structureEl) {
        structureEl.textContent = `${(environment.structureMaterialBonus * 100).toFixed(2)}%`;
    }
    if (rigEl) {
        rigEl.textContent = `${(environment.rigMaterialBonus * 100).toFixed(2)}%`;
    }
    if (effectiveEl) {
        effectiveEl.textContent = `${(environment.effectiveMaterialBonus * 100).toFixed(2)}%`;
    }
}

function getCraftBuildEnvironmentApiUrl() {
    return String(window.BLUEPRINT_DATA?.urls?.craft_build_environment || '').trim();
}

function parseCommaList(value) {
    return String(value || '')
        .split(',')
        .map((token) => String(token || '').trim())
        .filter(Boolean);
}

function parseCommaIntList(value) {
    return parseCommaList(value)
        .map((token) => Number(token) || 0)
        .filter((valueInt) => valueInt > 0);
}

function applySelectedStructureDerivedSettings() {
    const structureSelect = document.getElementById('buildStructureSelect');
    const structureIdInput = document.getElementById('buildStructureIdInput');
    const selectedOption = structureSelect
        ? structureSelect.options[structureSelect.selectedIndex]
        : null;

    const rigKeys = selectedOption ? parseCommaList(selectedOption.getAttribute('data-rig-keys')) : [];
    const rigKeySet = new Set(rigKeys.map((key) => key.toLowerCase()));
    const rigTypeIds = selectedOption ? parseCommaIntList(selectedOption.getAttribute('data-rig-type-ids')) : [];
    const structureTypeId = selectedOption
        ? (Number(selectedOption.getAttribute('data-structure-type-id')) || 0)
        : 0;
    const selectedStructureId = selectedOption
        ? (Number(selectedOption.getAttribute('data-structure-id')) || 0)
        : 0;
    const facilityTaxAttr = selectedOption
        ? String(selectedOption.getAttribute('data-facility-tax') || '').trim()
        : '';
    const facilityTaxParsed = Number(facilityTaxAttr);
    const facilityTax = (
        facilityTaxAttr !== ''
        && Number.isFinite(facilityTaxParsed)
        && facilityTaxParsed >= 0
    )
        ? facilityTaxParsed
        : null;

    if (structureIdInput) {
        structureIdInput.value = selectedStructureId > 0 ? String(selectedStructureId) : '';
    }

    const rigInputs = document.querySelectorAll('#configure-pane .build-rig-input[data-rig-key]');
    rigInputs.forEach((input) => {
        const key = String(input.getAttribute('data-rig-key') || '').trim().toLowerCase();
        input.disabled = true;
        input.checked = rigKeySet.size > 0 && rigKeySet.has(key);
    });

    const structureTypeIdInput = document.getElementById('industryFeeStructureTypeIdInput');
    if (structureTypeIdInput) {
        structureTypeIdInput.value = structureTypeId > 0 ? String(structureTypeId) : '';
        structureTypeIdInput.dataset.autoFilled = '1';
    }

    const rigTypeIdsInput = document.getElementById('industryFeeRigIdsInput');
    if (rigTypeIdsInput) {
        rigTypeIdsInput.value = rigTypeIds.length > 0 ? rigTypeIds.join(',') : '';
        rigTypeIdsInput.dataset.autoFilled = '1';
    }

    const facilityTaxInput = document.getElementById('industryFeeFacilityTaxInput');
    if (facilityTaxInput) {
        const canAutoFill = facilityTaxInput.dataset.autoFilled !== '0';
        if (facilityTax !== null) {
            if (canAutoFill) {
                facilityTaxInput.value = String(facilityTax);
                facilityTaxInput.dataset.autoFilled = '1';
            }
        } else if (facilityTaxInput.dataset.autoFilled === '1') {
            facilityTaxInput.value = '';
            facilityTaxInput.dataset.autoFilled = '0';
        }
    }

    updateBuildEnvironmentSummary();
}

function renderSystemStructureOptions(structures, environment) {
    const structureSelect = document.getElementById('buildStructureSelect');
    if (!structureSelect) {
        return;
    }

    const preferredStructureId = Number(environment?.structureId) || 0;
    const preferredStructureType = String(environment?.structureType || '').trim().toLowerCase();

    CRAFT_BUILD_SYSTEM_STATE.structuresById = new Map();

    const options = [];
    options.push({
        value: 'none',
        label: __('No structure selected'),
        structureId: 0,
        structureType: 'none',
        structureTypeId: 0,
        materialBonus: 0,
        rigKeys: [],
        rigTypeIds: [],
        facilityTax: null,
    });

    (Array.isArray(structures) ? structures : []).forEach((row) => {
        const structureId = Number(row?.structure_id) || 0;
        if (structureId <= 0) {
            return;
        }
        const structureType = String(row?.structure_type_key || '').trim().toLowerCase();
        const labelName = String(row?.structure_name || '').trim() || `Structure ${structureId}`;
        const typeName = String(row?.structure_type_name || '').trim();
        const materialBonus = Number(row?.material_bonus) || 0;
        const rigKeys = Array.from(new Set((Array.isArray(row?.rig_keys) ? row.rig_keys : []).map((key) => String(key || '').trim().toLowerCase()).filter(Boolean)));
        const rigTypeIds = Array.from(new Set((Array.isArray(row?.rig_type_ids) ? row.rig_type_ids : []).map((id) => Number(id) || 0).filter((id) => id > 0)));
        const structureTypeId = Number(row?.structure_type_id) || 0;
        const facilityTaxRaw = row?.facility_tax;
        const facilityTaxText = facilityTaxRaw === null || facilityTaxRaw === undefined
            ? ''
            : String(facilityTaxRaw).trim();
        const facilityTaxParsed = Number(facilityTaxText);
        const facilityTax = (
            facilityTaxText !== ''
            && Number.isFinite(facilityTaxParsed)
            && facilityTaxParsed >= 0
        )
            ? facilityTaxParsed
            : null;

        CRAFT_BUILD_SYSTEM_STATE.structuresById.set(structureId, row);
        const cachedSuffix = row?.is_cached ? ` - ${__('cached')}` : '';
        options.push({
            value: `structure:${structureId}`,
            label: `${typeName ? `${labelName} (${typeName})` : labelName}${cachedSuffix}`,
            structureId,
            structureType: structureType || 'none',
            structureTypeId,
            materialBonus: Math.max(0, materialBonus),
            rigKeys,
            rigTypeIds,
            facilityTax,
        });
    });

    const structureCacheNote = document.getElementById('buildStructureCacheNote');
    if (structureCacheNote) {
        const cachedTimes = (Array.isArray(structures) ? structures : [])
            .map((row) => Date.parse(String(row?.cached_at || '')) || 0)
            .filter((value) => value > 0);
        if (cachedTimes.length > 0) {
            const oldest = new Date(Math.min(...cachedTimes)).toISOString();
            structureCacheNote.textContent = `${__('Structure names and types are cached corporation data, not a live ESI read. Oldest refresh')}: ${formatIsoDateTime(oldest)}.`;
            structureCacheNote.classList.remove('d-none');
        } else if ((Array.isArray(structures) ? structures : []).length > 0) {
            structureCacheNote.textContent = __('Structure names and types are cached corporation data, not a live ESI read.');
            structureCacheNote.classList.remove('d-none');
        } else {
            structureCacheNote.classList.add('d-none');
        }
    }

    structureSelect.innerHTML = '';
    options.forEach((optionData) => {
        const option = document.createElement('option');
        option.value = optionData.value;
        option.textContent = optionData.label;
        option.setAttribute('data-structure-id', optionData.structureId > 0 ? String(optionData.structureId) : '');
        option.setAttribute('data-structure-type', optionData.structureType || 'none');
        option.setAttribute('data-structure-type-id', optionData.structureTypeId > 0 ? String(optionData.structureTypeId) : '');
        option.setAttribute('data-material-bonus', String(optionData.materialBonus || 0));
        option.setAttribute('data-rig-keys', optionData.rigKeys.join(','));
        option.setAttribute('data-rig-type-ids', optionData.rigTypeIds.join(','));
        option.setAttribute(
            'data-facility-tax',
            optionData.facilityTax !== null && optionData.facilityTax !== undefined
                ? String(optionData.facilityTax)
                : ''
        );
        structureSelect.appendChild(option);
    });

    let selectedOptionValue = 'none';
    if (preferredStructureId > 0) {
        const byId = options.find((opt) => opt.structureId === preferredStructureId);
        if (byId) {
            selectedOptionValue = byId.value;
        }
    }
    if (selectedOptionValue === 'none' && preferredStructureType) {
        const byType = options.find((opt) => opt.structureType === preferredStructureType);
        if (byType) {
            selectedOptionValue = byType.value;
        }
    }
    structureSelect.value = selectedOptionValue;
    applySelectedStructureDerivedSettings();
}

function applyResolvedBuildSystemContext(context, environment) {
    const system = context && typeof context === 'object' ? context.system : null;
    if (!system || typeof system !== 'object') {
        return;
    }

    const systemName = String(system.system_name || '').trim();
    const systemId = Number(system.system_id) || 0;
    const manufacturingIndexPercent = Number(system.manufacturing_cost_percent);
    const manufacturingIndexFraction = Number(system.manufacturing_cost_index);
    const inventionIndexFraction = Number(system.invention_cost_index);
    const copyingIndexFraction = Number(system.copying_cost_index);
    const reactionIndexFraction = Number(system.reaction_cost_index);
    const securityClass = String(system.security_class || '').trim().toUpperCase();

    const buildSystemInput = document.getElementById('buildSystemInput');
    if (buildSystemInput && systemName) {
        buildSystemInput.value = systemName;
    }

    const buildSystemIdInput = document.getElementById('buildSystemIdInput');
    if (buildSystemIdInput) {
        buildSystemIdInput.value = systemId > 0 ? String(systemId) : '';
    }

    const buildSystemIndexInput = document.getElementById('buildSystemIndexInput');
    if (buildSystemIndexInput && Number.isFinite(manufacturingIndexPercent)) {
        buildSystemIndexInput.value = String(Math.max(0, manufacturingIndexPercent));
    }

    const industryFeeSystemIdInput = document.getElementById('industryFeeSystemIdInput');
    if (industryFeeSystemIdInput && systemId > 0) {
        industryFeeSystemIdInput.value = String(systemId);
        industryFeeSystemIdInput.dataset.autoFilled = '1';
    }

    const industryFeeSecurityInput = document.getElementById('industryFeeSecurityInput');
    const securityCanAutoFill = industryFeeSecurityInput?.dataset.autoFilled !== '0';
    if (industryFeeSecurityInput && securityClass && securityCanAutoFill) {
        industryFeeSecurityInput.value = securityClass;
        industryFeeSecurityInput.dataset.autoFilled = '1';
    }

    const industryFeeManufacturingInput = document.getElementById('industryFeeManufacturingCostInput');
    const manufacturingCanAutoFill = industryFeeManufacturingInput?.dataset.autoFilled !== '0';
    if (industryFeeManufacturingInput && Number.isFinite(manufacturingIndexFraction) && manufacturingCanAutoFill) {
        industryFeeManufacturingInput.value = String(Math.max(0, manufacturingIndexFraction));
        industryFeeManufacturingInput.dataset.autoFilled = '1';
    }

    const industryFeeInventionInput = document.getElementById('industryFeeInventionCostInput');
    const inventionCanAutoFill = industryFeeInventionInput?.dataset.autoFilled !== '0';
    if (industryFeeInventionInput && Number.isFinite(inventionIndexFraction) && inventionCanAutoFill) {
        industryFeeInventionInput.value = String(Math.max(0, inventionIndexFraction));
        industryFeeInventionInput.dataset.autoFilled = '1';
    }

    const industryFeeCopyingInput = document.getElementById('industryFeeCopyingCostInput');
    const copyingCanAutoFill = industryFeeCopyingInput?.dataset.autoFilled !== '0';
    if (industryFeeCopyingInput && Number.isFinite(copyingIndexFraction) && copyingCanAutoFill) {
        industryFeeCopyingInput.value = String(Math.max(0, copyingIndexFraction));
        industryFeeCopyingInput.dataset.autoFilled = '1';
    }

    const industryFeeReactionInput = document.getElementById('industryFeeReactionCostInput');
    const reactionCanAutoFill = industryFeeReactionInput?.dataset.autoFilled !== '0';
    if (industryFeeReactionInput && Number.isFinite(reactionIndexFraction) && reactionCanAutoFill) {
        industryFeeReactionInput.value = String(Math.max(0, reactionIndexFraction));
        industryFeeReactionInput.dataset.autoFilled = '1';
    }

    renderSystemStructureOptions(context.structures || [], environment);
}

function clearAutoFilledIndustryFeeSystemContext() {
    const industryFeeSystemIdInput = document.getElementById('industryFeeSystemIdInput');
    if (industryFeeSystemIdInput && industryFeeSystemIdInput.dataset.autoFilled === '1') {
        industryFeeSystemIdInput.value = '';
    }

    const industryFeeSecurityInput = document.getElementById('industryFeeSecurityInput');
    if (industryFeeSecurityInput && industryFeeSecurityInput.dataset.autoFilled === '1') {
        industryFeeSecurityInput.value = '';
    }

    const industryFeeManufacturingInput = document.getElementById('industryFeeManufacturingCostInput');
    if (industryFeeManufacturingInput && industryFeeManufacturingInput.dataset.autoFilled === '1') {
        industryFeeManufacturingInput.value = '';
    }

    const industryFeeInventionInput = document.getElementById('industryFeeInventionCostInput');
    if (industryFeeInventionInput && industryFeeInventionInput.dataset.autoFilled === '1') {
        industryFeeInventionInput.value = '';
    }

    const industryFeeCopyingInput = document.getElementById('industryFeeCopyingCostInput');
    if (industryFeeCopyingInput && industryFeeCopyingInput.dataset.autoFilled === '1') {
        industryFeeCopyingInput.value = '';
    }

    const industryFeeReactionInput = document.getElementById('industryFeeReactionCostInput');
    if (industryFeeReactionInput && industryFeeReactionInput.dataset.autoFilled === '1') {
        industryFeeReactionInput.value = '';
    }

    const industryFeeFacilityTaxInput = document.getElementById('industryFeeFacilityTaxInput');
    if (industryFeeFacilityTaxInput && industryFeeFacilityTaxInput.dataset.autoFilled === '1') {
        industryFeeFacilityTaxInput.value = '';
    }
}

async function syncBuildEnvironmentFromSystem(options = {}) {
    const apiUrl = getCraftBuildEnvironmentApiUrl();
    if (!apiUrl) {
        return;
    }

    const environment = getBuildEnvironmentFromDom();
    const systemText = String(environment.system || '').trim();
    const systemId = Number(environment.systemId) || 0;
    if (!systemText && systemId <= 0) {
        return;
    }

    const signature = `${systemText}|${systemId}`;
    CRAFT_BUILD_SYSTEM_STATE.lastSignature = signature;
    CRAFT_BUILD_SYSTEM_STATE.loading = true;

    try {
        const url = new URL(apiUrl, window.location.origin);
        if (systemText) {
            url.searchParams.set('system', systemText);
        }
        if (systemId > 0) {
            url.searchParams.set('system_id', String(systemId));
        }
        if (Number(environment.structureId) > 0) {
            url.searchParams.set('structure_id', String(environment.structureId));
        }

        const response = await fetch(url.toString(), {
            headers: { 'X-Requested-With': 'XMLHttpRequest' },
        });
        if (!response.ok) {
            throw new Error(`Request failed with status ${response.status}`);
        }
        const payload = await response.json();
        if (signature !== CRAFT_BUILD_SYSTEM_STATE.lastSignature) {
            return;
        }
        if (!payload || payload.resolved !== true) {
            clearAutoFilledIndustryFeeSystemContext();
            return;
        }

        applyResolvedBuildSystemContext(payload, environment);
        if (options.markChanged !== false && typeof updateBuildEnvironmentSummary === 'function') {
            updateBuildEnvironmentSummary();
        }
    } catch (error) {
        console.error('[CraftBP] Failed resolving build environment', error);
    } finally {
        if (signature === CRAFT_BUILD_SYSTEM_STATE.lastSignature) {
            CRAFT_BUILD_SYSTEM_STATE.loading = false;
        }
    }
}

function initializeBuildEnvironmentSystemSync() {
    const buildSystemInput = document.getElementById('buildSystemInput');
    const buildSystemIdInput = document.getElementById('buildSystemIdInput');
    const buildStructureSelect = document.getElementById('buildStructureSelect');
    const buildStructureIdInput = document.getElementById('buildStructureIdInput');
    if (!buildSystemInput || !buildStructureSelect) {
        return;
    }

    const scheduleSync = () => {
        if (buildSystemIdInput) {
            buildSystemIdInput.value = '';
        }
        const buildSystemIndexInput = document.getElementById('buildSystemIndexInput');
        if (buildSystemIndexInput) {
            buildSystemIndexInput.value = '';
        }
        if (buildStructureIdInput) {
            buildStructureIdInput.value = '';
        }
        clearAutoFilledIndustryFeeSystemContext();
        if (buildStructureSelect) {
            buildStructureSelect.value = 'none';
            applySelectedStructureDerivedSettings();
        }
        if (CRAFT_BUILD_SYSTEM_STATE.debounceTimer) {
            window.clearTimeout(CRAFT_BUILD_SYSTEM_STATE.debounceTimer);
        }
        CRAFT_BUILD_SYSTEM_STATE.debounceTimer = window.setTimeout(() => {
            syncBuildEnvironmentFromSystem();
        }, 350);
    };

    buildSystemInput.addEventListener('input', scheduleSync);
    buildSystemInput.addEventListener('change', () => {
        if (CRAFT_BUILD_SYSTEM_STATE.debounceTimer) {
            window.clearTimeout(CRAFT_BUILD_SYSTEM_STATE.debounceTimer);
        }
        syncBuildEnvironmentFromSystem();
    });
    if (buildSystemIdInput) {
        buildSystemIdInput.addEventListener('change', scheduleSync);
    }

    buildStructureSelect.addEventListener('change', () => {
        applySelectedStructureDerivedSettings();
    });

    syncBuildEnvironmentFromSystem({ markChanged: false });
}

function parseIndustryFeeConfigFromUrl() {
    const parsed = { hasAny: false };
    try {
        const params = new URLSearchParams(window.location.search || '');
        const knownKeys = [
            'industry_fee_enabled',
            'industry_fee_structure_type_id',
            'industry_fee_security',
            'industry_fee_system_id',
            'industry_fee_manufacturing_cost',
            'industry_fee_invention_cost',
            'industry_fee_copying_cost',
            'industry_fee_reaction_cost',
            'industry_fee_facility_tax',
            'industry_fee_system_cost_bonus',
            'industry_fee_rig_ids',
            'industry_fee_alpha',
            'industry_fee_extra_params',
        ];
        parsed.hasAny = knownKeys.some((key) => params.has(key));
        if (!parsed.hasAny) {
            return parsed;
        }

        const parseMaybeNumber = (value) => {
            const numeric = Number(value);
            return Number.isFinite(numeric) ? numeric : null;
        };

        // Fees default on (matching the server); only an explicit falsy value
        // in the URL turns them off, not the mere absence of the key.
        const rawEnabled = params.get('industry_fee_enabled');
        parsed.enabled = rawEnabled === null
            ? true
            : !['0', 'false', 'no', 'off'].includes(String(rawEnabled).trim().toLowerCase());
        parsed.structure_type_id = parseMaybeNumber(params.get('industry_fee_structure_type_id'));
        parsed.security = String(params.get('industry_fee_security') || 'HIGH_SEC').trim().toUpperCase();
        parsed.system_id = parseMaybeNumber(params.get('industry_fee_system_id'));
        parsed.manufacturing_cost = parseMaybeNumber(params.get('industry_fee_manufacturing_cost'));
        parsed.invention_cost = parseMaybeNumber(params.get('industry_fee_invention_cost'));
        parsed.copying_cost = parseMaybeNumber(params.get('industry_fee_copying_cost'));
        parsed.reaction_cost = parseMaybeNumber(params.get('industry_fee_reaction_cost'));
        parsed.facility_tax = parseMaybeNumber(params.get('industry_fee_facility_tax'));
        parsed.system_cost_bonus = parseMaybeNumber(params.get('industry_fee_system_cost_bonus'));
        parsed.rig_ids = String(params.get('industry_fee_rig_ids') || '')
            .split(',')
            .map((token) => Number(String(token || '').trim()) || 0)
            .filter((id) => id > 0);
        parsed.alpha = ['1', 'true', 'yes', 'on'].includes(String(params.get('industry_fee_alpha') || '').trim().toLowerCase());
        parsed.extra_params = String(params.get('industry_fee_extra_params') || '').trim();
    } catch (e) {
        // ignore
    }
    return parsed;
}

function getIndustryFeeConfigFromDom() {
    const getNumber = (id) => {
        const input = document.getElementById(id);
        if (!input) {
            return null;
        }
        const raw = String(input.value || '').trim();
        if (!raw) {
            return null;
        }
        const value = Number(raw);
        return Number.isFinite(value) ? value : null;
    };

    const rigIds = String(document.getElementById('industryFeeRigIdsInput')?.value || '')
        .split(',')
        .map((token) => Number(String(token || '').trim()) || 0)
        .filter((id) => id > 0);

    return {
        enabled: Boolean(document.getElementById('industryFeeEnabledInput')?.checked),
        structure_type_id: getNumber('industryFeeStructureTypeIdInput'),
        security: String(document.getElementById('industryFeeSecurityInput')?.value || 'HIGH_SEC').trim().toUpperCase(),
        system_id: (() => {
            const explicit = getNumber('industryFeeSystemIdInput');
            if (explicit) {
                return explicit;
            }
            return resolveBuildEnvironmentSystemId();
        })(),
        manufacturing_cost: getNumber('industryFeeManufacturingCostInput'),
        invention_cost: getNumber('industryFeeInventionCostInput'),
        copying_cost: getNumber('industryFeeCopyingCostInput'),
        reaction_cost: getNumber('industryFeeReactionCostInput'),
        facility_tax: getNumber('industryFeeFacilityTaxInput'),
        system_cost_bonus: getNumber('industryFeeSystemCostBonusInput'),
        rig_ids: Array.from(new Set(rigIds)),
        alpha: Boolean(document.getElementById('industryFeeAlphaInput')?.checked),
        extra_params: String(document.getElementById('industryFeeExtraParamsInput')?.value || '').trim(),
    };
}

function resolveBuildEnvironmentSystemId() {
    const buildSystemIdInput = document.getElementById('buildSystemIdInput');
    const explicitSystemId = Number(String(buildSystemIdInput?.value || '').trim());
    if (Number.isFinite(explicitSystemId) && explicitSystemId > 0) {
        return Math.floor(explicitSystemId);
    }
    return null;
}

function syncIndustryFeeSystemIdPrefill() {
    const systemIdInput = document.getElementById('industryFeeSystemIdInput');
    if (!systemIdInput) {
        return;
    }
    const hasExplicit = String(systemIdInput.value || '').trim() !== '';
    if (hasExplicit && systemIdInput.dataset.autoFilled !== '1') {
        return;
    }
    const resolvedId = resolveBuildEnvironmentSystemId();
    if (resolvedId && resolvedId > 0) {
        systemIdInput.value = String(resolvedId);
        systemIdInput.dataset.autoFilled = '1';
    } else if (systemIdInput.dataset.autoFilled === '1') {
        systemIdInput.value = '';
        systemIdInput.dataset.autoFilled = '0';
    }
}

function initializeIndustryFeeSystemIdPrefill() {
    const buildSystemInput = document.getElementById('buildSystemInput');
    const buildSystemIdInput = document.getElementById('buildSystemIdInput');
    const systemIdInput = document.getElementById('industryFeeSystemIdInput');
    if (!buildSystemInput || !systemIdInput) {
        return;
    }

    if (!String(systemIdInput.value || '').trim()) {
        systemIdInput.dataset.autoFilled = '1';
        syncIndustryFeeSystemIdPrefill();
    }

    buildSystemInput.addEventListener('input', syncIndustryFeeSystemIdPrefill);
    buildSystemInput.addEventListener('change', syncIndustryFeeSystemIdPrefill);
    if (buildSystemIdInput) {
        buildSystemIdInput.addEventListener('input', syncIndustryFeeSystemIdPrefill);
        buildSystemIdInput.addEventListener('change', syncIndustryFeeSystemIdPrefill);
    }
    systemIdInput.addEventListener('input', () => {
        systemIdInput.dataset.autoFilled = '0';
    });

    const securityInput = document.getElementById('industryFeeSecurityInput');
    if (securityInput) {
        securityInput.addEventListener('change', () => {
            securityInput.dataset.autoFilled = '0';
        });
        securityInput.addEventListener('input', () => {
            securityInput.dataset.autoFilled = '0';
        });
    }

    const manufacturingCostInput = document.getElementById('industryFeeManufacturingCostInput');
    if (manufacturingCostInput) {
        manufacturingCostInput.addEventListener('change', () => {
            manufacturingCostInput.dataset.autoFilled = '0';
        });
        manufacturingCostInput.addEventListener('input', () => {
            manufacturingCostInput.dataset.autoFilled = '0';
        });
    }

    const inventionCostInput = document.getElementById('industryFeeInventionCostInput');
    if (inventionCostInput) {
        inventionCostInput.addEventListener('change', () => {
            inventionCostInput.dataset.autoFilled = '0';
        });
        inventionCostInput.addEventListener('input', () => {
            inventionCostInput.dataset.autoFilled = '0';
        });
    }

    const copyingCostInput = document.getElementById('industryFeeCopyingCostInput');
    if (copyingCostInput) {
        copyingCostInput.addEventListener('change', () => {
            copyingCostInput.dataset.autoFilled = '0';
        });
        copyingCostInput.addEventListener('input', () => {
            copyingCostInput.dataset.autoFilled = '0';
        });
    }

    const reactionCostInput = document.getElementById('industryFeeReactionCostInput');
    if (reactionCostInput) {
        reactionCostInput.addEventListener('change', () => {
            reactionCostInput.dataset.autoFilled = '0';
        });
        reactionCostInput.addEventListener('input', () => {
            reactionCostInput.dataset.autoFilled = '0';
        });
    }

    const facilityTaxInput = document.getElementById('industryFeeFacilityTaxInput');
    if (facilityTaxInput) {
        facilityTaxInput.addEventListener('change', () => {
            facilityTaxInput.dataset.autoFilled = '0';
        });
        facilityTaxInput.addEventListener('input', () => {
            facilityTaxInput.dataset.autoFilled = '0';
        });
    }
}

function applyIndustryFeeConfigToDom(config) {
    if (!config || typeof config !== 'object') {
        return;
    }
    const setValue = (id, value) => {
        const input = document.getElementById(id);
        if (!input) {
            return;
        }
        input.value = value === null || value === undefined ? '' : String(value);
    };

    const enabledInput = document.getElementById('industryFeeEnabledInput');
    if (enabledInput && config.enabled !== undefined) {
        enabledInput.checked = Boolean(config.enabled);
    }
    setValue('industryFeeStructureTypeIdInput', config.structure_type_id);
    setValue('industryFeeSystemIdInput', config.system_id);
    setValue('industryFeeManufacturingCostInput', config.manufacturing_cost);
    setValue('industryFeeInventionCostInput', config.invention_cost);
    setValue('industryFeeCopyingCostInput', config.copying_cost);
    setValue('industryFeeReactionCostInput', config.reaction_cost);
    setValue('industryFeeFacilityTaxInput', config.facility_tax);
    setValue('industryFeeSystemCostBonusInput', config.system_cost_bonus);
    setValue('industryFeeRigIdsInput', Array.isArray(config.rig_ids) ? config.rig_ids.join(',') : '');
    setValue('industryFeeExtraParamsInput', config.extra_params || '');

    const securityInput = document.getElementById('industryFeeSecurityInput');
    if (securityInput && config.security) {
        securityInput.value = String(config.security).toUpperCase();
    }
    const alphaInput = document.getElementById('industryFeeAlphaInput');
    if (alphaInput && config.alpha !== undefined) {
        alphaInput.checked = Boolean(config.alpha);
    }
}

function restoreMETEFromLocalStorage(storageKey) {
    const urlUseIds = parseUseBlueprintIdsFromUrl();
    const urlBuildEnvironment = parseBuildEnvironmentFromUrl();
    const urlIndustryFee = parseIndustryFeeConfigFromUrl();

    try {
        const savedConfig = localStorage.getItem(storageKey);
        if (!savedConfig) {
            craftBPDebugLog('No saved Configure settings in localStorage');
            // Even without localStorage, URL can still carry BP selection.
            if (urlUseIds.size > 0) {
                document.querySelectorAll('#configure-pane input.bp-use-input[data-blueprint-type-id]').forEach((input) => {
                    const typeId = Number(input.getAttribute('data-blueprint-type-id')) || 0;
                    if (!typeId || input.disabled) {
                        return;
                    }
                    const card = input.closest('.craft-bp-card');
                    const isOwned = input.getAttribute('data-blueprint-owned') === 'true'
                        || input.getAttribute('data-owned-bpc') === 'true'
                        || input.getAttribute('data-owned-bpo') === 'true'
                        || card?.getAttribute('data-blueprint-owned') === 'true'
                        || card?.getAttribute('data-owned-bpc') === 'true'
                        || card?.getAttribute('data-owned-bpo') === 'true'
                        || (function() {
                            const bp = blueprintConfigsByTypeId?.get?.(typeId);
                            return Boolean(bp && (bp.is_owned || bp.user_owns || bp.isOwned));
                        })();
                    const productTypeId = Number(input.getAttribute('data-product-type-id')) || typeId;
                    const isPlannedForProduction = isProductPlannedForProduction(productTypeId);
                    if (urlUseIds.has(typeId)) {
                        input.checked = true;
                    } else if (!isOwned || !isPlannedForProduction) {
                        input.checked = false;
                    }
                });
            }
            if (urlBuildEnvironment.hasAny) {
                applyBuildEnvironmentToDom(urlBuildEnvironment);
            }
            if (urlIndustryFee.hasAny) {
                applyIndustryFeeConfigToDom(urlIndustryFee);
            }
            updateBuildEnvironmentSummary();
            if (typeof syncConfigureVisibilityWithPlan === 'function') {
                syncConfigureVisibilityWithPlan();
            }
            return;
        }

        const config = JSON.parse(savedConfig);
        craftBPDebugLog('Restoring Configure settings from localStorage:', config);

        // Apply saved values to inputs
        for (const [typeId, bpConfig] of Object.entries(config.blueprintConfigs || {})) {
            if (bpConfig.me !== undefined) {
                const meInput = document.querySelector(`input[name="me_${typeId}"]`);
                if (meInput && !meInput.value) {  // Only set if input is empty
                    meInput.value = bpConfig.me;
                }
            }
            if (bpConfig.te !== undefined) {
                const teInput = document.querySelector(`input[name="te_${typeId}"]`);
                if (teInput && !teInput.value) {  // Only set if input is empty
                    teInput.value = bpConfig.te;
                }
            }
            if (bpConfig.use !== undefined) {
                const useInput = document.querySelector(`#configure-pane input.bp-use-input[data-blueprint-type-id="${typeId}"]`);
                if (useInput && !useInput.disabled) {
                    useInput.checked = Boolean(bpConfig.use);
                }
            }
        }

        if (config.buildEnvironment && typeof config.buildEnvironment === 'object') {
            applyBuildEnvironmentToDom(config.buildEnvironment);
        }
        if (config.industryFee && typeof config.industryFee === 'object') {
            applyIndustryFeeConfigToDom(config.industryFee);
        }

        // URL override for easy sharing/bookmarking when present.
        if (urlUseIds.size > 0) {
            document.querySelectorAll('#configure-pane input.bp-use-input[data-blueprint-type-id]').forEach((input) => {
                const typeId = Number(input.getAttribute('data-blueprint-type-id')) || 0;
                if (!typeId || input.disabled) {
                    return;
                }
                const card = input.closest('.craft-bp-card');
                const isOwned = input.getAttribute('data-blueprint-owned') === 'true'
                    || input.getAttribute('data-owned-bpc') === 'true'
                    || input.getAttribute('data-owned-bpo') === 'true'
                    || card?.getAttribute('data-blueprint-owned') === 'true'
                    || card?.getAttribute('data-owned-bpc') === 'true'
                    || card?.getAttribute('data-owned-bpo') === 'true'
                    || (function() {
                        const bp = blueprintConfigsByTypeId?.get?.(typeId);
                        return Boolean(bp && (bp.is_owned || bp.user_owns || bp.isOwned));
                    })();
                const productTypeId = Number(input.getAttribute('data-product-type-id')) || typeId;
                const isPlannedForProduction = isProductPlannedForProduction(productTypeId);
                if (urlUseIds.has(typeId)) {
                    input.checked = true;
                } else if (!isOwned || !isPlannedForProduction) {
                    input.checked = false;
                }
            });
        }
        if (urlBuildEnvironment.hasAny) {
            applyBuildEnvironmentToDom(urlBuildEnvironment);
        }
        if (urlIndustryFee.hasAny) {
            applyIndustryFeeConfigToDom(urlIndustryFee);
        }

        updateBuildEnvironmentSummary();
        if (typeof syncConfigureVisibilityWithPlan === 'function') {
            syncConfigureVisibilityWithPlan();
        }
        craftBPDebugLog('Configure settings restored from localStorage');
    } catch (error) {
        console.error('Error restoring from localStorage:', error);
    }
}

/**
 * Apply pending ME/TE changes by recalculating via AJAX without page reload
 * Called when user switches away from Config tab
 */
function applyPendingMETEChanges() {
    if (!window.craftBPFlags?.hasPendingMETEChanges) {
        return false; // No changes to apply
    }

    craftBPDebugLog('Applying pending Configure changes without page reload...');

    try {
        window.craftBPFlags.hasPendingMETEChanges = false;
        updateMETEIndicator();

        // Get current configuration values
        const config = getCurrentMETEConfig();
        const runs = parseInt(document.getElementById('runsInput')?.value || 1);

        // Build URL with current Configure values silently
        const cleanUrl = new URL(window.location.pathname, window.location.origin);

        // Copy over params we want to keep
        const paramsToKeep = ['buy', 'next', 'sim', 'draft'];
        const originalUrl = new URL(window.location.href);
        for (const param of paramsToKeep) {
            const value = originalUrl.searchParams.get(param);
            if (value) {
                cleanUrl.searchParams.set(param, value);
            }
        }

        // Persist current Buy/Prod decisions
        saveBuyCraftStateToStorage();
        const buyDecisions = getCurrentBuyCraftDecisions();
        if (buyDecisions.length > 0) {
            cleanUrl.searchParams.set('buy', buyDecisions.join(','));
        } else {
            cleanUrl.searchParams.delete('buy');
        }

        // Set ME/TE for main blueprint
        cleanUrl.searchParams.set('runs', runs);
        cleanUrl.searchParams.set('me', config.mainME || 0);
        cleanUrl.searchParams.set('te', config.mainTE || 0);

        // Set ME/TE for all blueprints
        const useBlueprintTypeIds = [];
        for (const [typeId, bpConfig] of Object.entries(config.blueprintConfigs)) {
            if (bpConfig.me !== undefined) {
                cleanUrl.searchParams.set(`me_${typeId}`, bpConfig.me);
            }
            if (bpConfig.te !== undefined) {
                cleanUrl.searchParams.set(`te_${typeId}`, bpConfig.te);
            }
            if (bpConfig.use === true || bpConfig.use === 1 || bpConfig.use === '1') {
                const numericTypeId = Number(typeId) || 0;
                if (numericTypeId > 0) {
                    useBlueprintTypeIds.push(numericTypeId);
                }
            }
        }

        if (useBlueprintTypeIds.length > 0) {
            cleanUrl.searchParams.set('use_bp', useBlueprintTypeIds.join(','));
        }

        const buildEnvironment = config.buildEnvironment || {};
        if (buildEnvironment.system) {
            cleanUrl.searchParams.set('build_system', buildEnvironment.system);
        }
        if (Number.isFinite(buildEnvironment.systemId) && buildEnvironment.systemId > 0) {
            cleanUrl.searchParams.set('build_system_id', buildEnvironment.systemId);
        }
        if (Number.isFinite(buildEnvironment.systemIndex) && buildEnvironment.systemIndex > 0) {
            cleanUrl.searchParams.set('build_system_index', buildEnvironment.systemIndex);
        }
        if (buildEnvironment.structureType && buildEnvironment.structureType !== 'none') {
            cleanUrl.searchParams.set('build_structure', buildEnvironment.structureType);
        }
        if (Number.isFinite(buildEnvironment.structureId) && buildEnvironment.structureId > 0) {
            cleanUrl.searchParams.set('build_structure_id', buildEnvironment.structureId);
        }
        if (Array.isArray(buildEnvironment.rigKeys) && buildEnvironment.rigKeys.length > 0) {
            cleanUrl.searchParams.set('build_rigs', buildEnvironment.rigKeys.join(','));
        }

        const industryFee = config.industryFee || {};
        cleanUrl.searchParams.set('industry_fee_enabled', industryFee.enabled ? '1' : '0');
        if (industryFee.structure_type_id) {
            cleanUrl.searchParams.set('industry_fee_structure_type_id', industryFee.structure_type_id);
        }
        if (industryFee.security) {
            cleanUrl.searchParams.set('industry_fee_security', industryFee.security);
        }
        if (industryFee.system_id) {
            cleanUrl.searchParams.set('industry_fee_system_id', industryFee.system_id);
        }
        if (industryFee.manufacturing_cost !== null && industryFee.manufacturing_cost !== undefined) {
            cleanUrl.searchParams.set('industry_fee_manufacturing_cost', industryFee.manufacturing_cost);
        }
        if (industryFee.invention_cost !== null && industryFee.invention_cost !== undefined) {
            cleanUrl.searchParams.set('industry_fee_invention_cost', industryFee.invention_cost);
        }
        if (industryFee.copying_cost !== null && industryFee.copying_cost !== undefined) {
            cleanUrl.searchParams.set('industry_fee_copying_cost', industryFee.copying_cost);
        }
        if (industryFee.reaction_cost !== null && industryFee.reaction_cost !== undefined) {
            cleanUrl.searchParams.set('industry_fee_reaction_cost', industryFee.reaction_cost);
        }
        if (industryFee.facility_tax !== null && industryFee.facility_tax !== undefined) {
            cleanUrl.searchParams.set('industry_fee_facility_tax', industryFee.facility_tax);
        }
        if (industryFee.system_cost_bonus !== null && industryFee.system_cost_bonus !== undefined) {
            cleanUrl.searchParams.set('industry_fee_system_cost_bonus', industryFee.system_cost_bonus);
        }
        if (Array.isArray(industryFee.rig_ids) && industryFee.rig_ids.length > 0) {
            cleanUrl.searchParams.set('industry_fee_rig_ids', industryFee.rig_ids.join(','));
        }
        cleanUrl.searchParams.set('industry_fee_alpha', industryFee.alpha ? '1' : '0');
        if (industryFee.extra_params) {
            cleanUrl.searchParams.set('industry_fee_extra_params', industryFee.extra_params);
        }

        // Keep the target tab (where user is switching to)
        const targetTab = window.craftBPFlags.switchingToTab || 'materials';
        cleanUrl.searchParams.set('active_tab', targetTab);
        persistCraftMainTabState(targetTab);

        try {
            window.history.replaceState(window.history.state, '', cleanUrl.toString());
        } catch (e) {
            // Ignore replaceState errors
        }

        saveCraftUiStateToStorage();

        if (typeof refreshLiveCraftPayloadFromConfigure === 'function') {
            refreshLiveCraftPayloadFromConfigure({ force: true });
        }
        return true;
    } catch (error) {
        console.error('Error applying Configure changes:', error);
        return false;
    }
}

/**
 * Get current ME/TE configuration from Config tab
 */
function getCurrentMETEConfig() {
    const config = {
        mainME: 0,
        mainTE: 0,
        blueprintConfigs: {},
        buildEnvironment: {},
        industryFee: {}
    };

    // Get ME/TE inputs from config tab
    const meTeInputs = document.querySelectorAll('#configure-pane input[name^="me_"], #configure-pane input[name^="te_"]');
    const useBpInputs = document.querySelectorAll('#configure-pane input.bp-use-input[data-blueprint-type-id]');

    craftBPDebugLog(`getCurrentMETEConfig: Found ${meTeInputs.length} ME/TE inputs and ${useBpInputs.length} Use-BP toggles`);

    meTeInputs.forEach(input => {
        const name = input.name;
        const value = parseInt(input.value) || 0;

        craftBPDebugLog(`Input ${name} = ${value}`);

        if (name.startsWith('me_')) {
            const typeId = name.replace('me_', '');
            if (!config.blueprintConfigs[typeId]) {
                config.blueprintConfigs[typeId] = {};
            }
            config.blueprintConfigs[typeId].me = Math.max(0, Math.min(value, 10));

            // If this is the main blueprint, store it separately
            const currentBpId = getCurrentBlueprintTypeId();
            if (parseInt(typeId) === parseInt(currentBpId)) {
                config.mainME = config.blueprintConfigs[typeId].me;
                craftBPDebugLog(`Detected main blueprint ME: ${config.mainME}`);
            }
        } else if (name.startsWith('te_')) {
            const typeId = name.replace('te_', '');
            if (!config.blueprintConfigs[typeId]) {
                config.blueprintConfigs[typeId] = {};
            }
            config.blueprintConfigs[typeId].te = Math.max(0, Math.min(value, 20));

            // If this is the main blueprint, store it separately
            const currentBpId = getCurrentBlueprintTypeId();
            if (parseInt(typeId) === parseInt(currentBpId)) {
                config.mainTE = config.blueprintConfigs[typeId].te;
                craftBPDebugLog(`Detected main blueprint TE: ${config.mainTE}`);
            }
        }
    });

    useBpInputs.forEach((input) => {
        const blueprintTypeId = String(Number(input.getAttribute('data-blueprint-type-id')) || '');
        if (!blueprintTypeId) {
            return;
        }
        if (!config.blueprintConfigs[blueprintTypeId]) {
            config.blueprintConfigs[blueprintTypeId] = {};
        }
        config.blueprintConfigs[blueprintTypeId].use = (!input.disabled && input.checked) ? 1 : 0;
    });

    config.buildEnvironment = getBuildEnvironmentFromDom();
    config.industryFee = getIndustryFeeConfigFromDom();

    return config;
}

/**
 * Get current blueprint type ID from the page
 */
function getCurrentBlueprintTypeId() {
    // First try to get from page data
    if (window.BLUEPRINT_DATA?.bp_type_id) {
        return window.BLUEPRINT_DATA.bp_type_id;
    }

    // Try to get from URL path
    const pathMatch = window.location.pathname.match(/\/craft\/(\d+)\//);
    if (pathMatch) {
        return pathMatch[1];
    }

    // Fallback: try to get from page data (legacy)
    return window.BLUEPRINT_DATA?.type_id;
}

/**
 * Show loading indicator during recalculation
 */
function showLoadingIndicator() {
    // Add loading overlay or spinner
    const indicator = document.createElement('div');
    indicator.id = 'craft-bp-loading';
    indicator.innerHTML = `
        <div class="d-flex justify-content-center align-items-center position-fixed top-0 start-0 w-100 h-100"
            style="background: rgba(0,0,0,0.7); z-index: 9999;">
            <div class="bg-white rounded p-4 text-center">
                <div class="spinner-border text-primary mb-3" role="status">
                    <span class="visually-hidden">${__('Loading...')}</span>
                </div>
                <p class="mb-0">${__('Recalculating with new ME/TE values...')}</p>
            </div>
        </div>
    `;
    document.body.appendChild(indicator);
}

/**
 * Hide loading indicator
 */
function hideLoadingIndicator() {
    const indicator = document.getElementById('craft-bp-loading');
    if (indicator) {
        indicator.remove();
    }
}

function getIndustryFeeApiUrl() {
    return String(window.BLUEPRINT_DATA?.urls?.craft_industry_fees || '').trim();
}

function collectIndustryFeeJobs() {
    const jobsByProductType = new Map();
    const addJob = (productTypeId, runs) => {
        const numericProductTypeId = Number(productTypeId) || 0;
        const numericRuns = Math.max(0, Math.ceil(Number(runs) || 0));
        if (!numericProductTypeId || numericRuns <= 0) {
            return;
        }
        jobsByProductType.set(
            numericProductTypeId,
            (jobsByProductType.get(numericProductTypeId) || 0) + numericRuns
        );
    };

    // Main / Multi-product manufacturing jobs from basket or fallback.
    const basketProducts = (typeof getBasketProducts === 'function') ? getBasketProducts() : [];
    if (Array.isArray(basketProducts) && basketProducts.length > 0) {
        basketProducts.forEach((p) => {
            const pTypeId = Number(p.product_type_id || p.productTypeId || 0);
            const pRuns = Number(p.runs || 0) || 0;
            if (pTypeId > 0 && pRuns > 0) {
                addJob(pTypeId, pRuns);
            }
        });
    } else {
        const mainProductTypeId = getProductTypeIdValue();
        const mainRuns = Number(document.getElementById('runsInput')?.value || window.BLUEPRINT_DATA?.num_runs || 0) || 0;
        addJob(mainProductTypeId, mainRuns);
    }

    // Produced sub-components based on current Buy/Prod switches.
    const cycles = (window.SimulationAPI && typeof window.SimulationAPI.getProductionCycles === 'function')
        ? (window.SimulationAPI.getProductionCycles() || [])
        : [];
    cycles.forEach((entry) => {
        const typeId = Number(entry?.typeId || entry?.type_id || 0) || 0;
        const runs = Number(entry?.cycles || 0) || 0;
        addJob(typeId, runs);
    });

    return Array.from(jobsByProductType.entries())
        .map(([product_id, runs]) => ({ product_id, runs }))
        .sort((left, right) => Number(left.product_id) - Number(right.product_id));
}

function buildIndustryFeeSignature(industryFeeConfig, jobs) {
    return JSON.stringify({
        cfg: industryFeeConfig || {},
        jobs: Array.isArray(jobs) ? jobs : [],
    });
}

function getCurrentIndustryFeeContext() {
    const feeConfig = getIndustryFeeConfigFromDom();
    const jobs = collectIndustryFeeJobs();
    const signature = buildIndustryFeeSignature(feeConfig, jobs);
    return { feeConfig, jobs, signature };
}

function isIndustryFeeEstimateCurrent(context = null) {
    const ctx = context || getCurrentIndustryFeeContext();
    if (!ctx?.feeConfig?.enabled || !Array.isArray(ctx?.jobs) || ctx.jobs.length === 0) {
        return true;
    }
    if (!CRAFT_INDUSTRY_FEE_STATE.loaded || CRAFT_INDUSTRY_FEE_STATE.loading) {
        return false;
    }
    return String(CRAFT_INDUSTRY_FEE_STATE.signature || '') === String(ctx.signature || '');
}

function getIndustryFeeTotalCost(context = null) {
    const ctx = context || getCurrentIndustryFeeContext();
    if (!isIndustryFeeEstimateCurrent(ctx)) {
        return 0;
    }
    return Math.max(0, Number(CRAFT_INDUSTRY_FEE_STATE.totalJobCost) || 0);
}

function getIndustryFeeProductNameMap() {
    const map = new Map();
    const payload = window.BLUEPRINT_DATA || {};

    const addName = (typeId, rawName) => {
        const numericTypeId = Number(typeId) || 0;
        const name = String(rawName || '').trim();
        if (!numericTypeId || !name || map.has(numericTypeId)) {
            return;
        }
        map.set(numericTypeId, name);
    };

    const basketProducts = (typeof getBasketProducts === 'function') ? getBasketProducts() : [];
    if (Array.isArray(basketProducts) && basketProducts.length > 0) {
        basketProducts.forEach((p) => {
            addName(
                p.product_type_id || p.productTypeId || 0,
                p.product_name || p.productName || p.blueprint_name || p.name || ''
            );
        });
    }

    addName(
        payload.product_type_id || payload.productTypeId || 0,
        payload.product_name || payload.productName || payload.bp_name || payload.name || ''
    );

    if (window.SimulationAPI && typeof window.SimulationAPI.getProductionCycles === 'function') {
        const cycles = window.SimulationAPI.getProductionCycles() || [];
        cycles.forEach((row) => {
            addName(
                row?.typeId || row?.type_id || 0,
                row?.typeName || row?.type_name || row?.name || ''
            );
        });
    }

    document.querySelectorAll('#financialItemsBody tr[data-type-id]').forEach((row) => {
        const typeId = Number(row.getAttribute('data-type-id')) || 0;
        const nameEl = row.querySelector('.craft-planner-item-name');
        const fallbackCell = row.querySelector('td');
        const name = String(
            (nameEl && nameEl.textContent) || (fallbackCell && fallbackCell.textContent) || ''
        ).trim();
        addName(typeId, name);
    });

    return map;
}

function renderIndustryFeeBreakdown(context = null) {
    const sectionEl = document.getElementById('industryFeeBreakdownSection');
    const statusEl = document.getElementById('industryFeeBreakdownStatus');
    const bodyEl = document.getElementById('industryFeeBreakdownBody');
    if (!sectionEl || !statusEl || !bodyEl) {
        return;
    }

    const totalRunsEl = document.getElementById('industryFeeBreakdownTotalRuns');
    const totalManufacturingEl = document.getElementById('industryFeeBreakdownTotalManufacturing');
    const totalFeesEl = document.getElementById('industryFeeBreakdownTotalFees');

    const resetTotals = () => {
        if (totalRunsEl) totalRunsEl.textContent = '0';
        if (totalManufacturingEl) totalManufacturingEl.textContent = formatPrice(0);
        if (totalFeesEl) totalFeesEl.textContent = formatPrice(0);
    };

    const ctx = context || getCurrentIndustryFeeContext();
    const enabled = Boolean(ctx?.feeConfig?.enabled);
    const hasJobsRequested = Array.isArray(ctx?.jobs) && ctx.jobs.length > 0;
    const isCurrent = isIndustryFeeEstimateCurrent(ctx);
    const hasErrors = isCurrent
        && Array.isArray(CRAFT_INDUSTRY_FEE_STATE.errors)
        && CRAFT_INDUSTRY_FEE_STATE.errors.length > 0;
    const rows = isCurrent && Array.isArray(CRAFT_INDUSTRY_FEE_STATE.jobs)
        ? CRAFT_INDUSTRY_FEE_STATE.jobs
        : [];

    bodyEl.innerHTML = '';
    resetTotals();

    if (!enabled || !hasJobsRequested) {
        sectionEl.classList.add('d-none');
        statusEl.textContent = '';
        return;
    }

    sectionEl.classList.remove('d-none');
    if (!isCurrent) {
        statusEl.textContent = CRAFT_INDUSTRY_FEE_STATE.loading
            ? __('Calculating fees...')
            : __('Fees are stale. Click "Re-calculate taxes".');
        return;
    }
    if (hasErrors) {
        statusEl.textContent = __('Fee lookup returned errors. Review logs and retry.');
    } else {
        statusEl.textContent = __('Manufacturing job installation fees from EVERef.');
    }

    if (rows.length === 0) {
        return;
    }

    const nameMap = getIndustryFeeProductNameMap();
    const toFee = (value) => Math.max(0, Number(value) || 0);

    let totalRuns = 0;
    let totalManufacturing = 0;
    let totalFees = 0;

    const normalizedRows = rows
        .map((row) => {
            const productId = Number(row?.product_id) || 0;
            const runs = Math.max(0, Math.ceil(Number(row?.runs) || 0));
            const sections = (row?.section_job_costs && typeof row.section_job_costs === 'object')
                ? row.section_job_costs
                : {};
            const manufacturing = toFee(sections.manufacturing);
            const total = manufacturing;
            const typeName = nameMap.get(productId) || `${__('Type')} ${productId}`;
            return {
                productId,
                typeName,
                runs,
                manufacturing,
                total,
            };
        })
        .filter((row) => row.productId > 0 && row.total > 0)
        .sort((left, right) => {
            if (right.total !== left.total) {
                return right.total - left.total;
            }
            return left.typeName.localeCompare(right.typeName, undefined, { sensitivity: 'base' });
        });

    normalizedRows.forEach((row) => {
        totalRuns += row.runs;
        totalManufacturing += row.manufacturing;
        totalFees += row.total;

        const tr = document.createElement('tr');
        tr.innerHTML = `
            <td>
                <div class="fw-semibold">${escapeHtml(row.typeName)}</div>
            </td>
            <td class="text-end">${formatInteger(row.runs)}</td>
            <td class="text-end">${formatPrice(row.manufacturing)}</td>
            <td class="text-end fw-semibold">${formatPrice(row.total)}</td>
        `;
        bodyEl.appendChild(tr);
    });

    if (totalRunsEl) totalRunsEl.textContent = formatInteger(totalRuns);
    if (totalManufacturingEl) totalManufacturingEl.textContent = formatPrice(totalManufacturing);
    if (totalFeesEl) totalFeesEl.textContent = formatPrice(totalFees);
}

function syncIndustryFeeManualControls() {
    const button = document.getElementById('calculateIndustryFeesBtn');
    if (!button) {
        return;
    }
    const ctx = getCurrentIndustryFeeContext();
    const endpoint = getIndustryFeeApiUrl();
    const hasEndpoint = Boolean(endpoint);
    const enabled = Boolean(ctx?.feeConfig?.enabled);
    const hasJobs = Array.isArray(ctx?.jobs) && ctx.jobs.length > 0;
    const hasErrors = Array.isArray(CRAFT_INDUSTRY_FEE_STATE.errors) && CRAFT_INDUSTRY_FEE_STATE.errors.length > 0;
    const isCurrent = isIndustryFeeEstimateCurrent(ctx);

    button.classList.remove('btn-outline-warning', 'btn-warning', 'btn-outline-secondary');
    if (!enabled) {
        button.disabled = true;
        button.classList.add('btn-outline-secondary');
        button.innerHTML = `<i class="fas fa-receipt me-1"></i>${escapeHtml(__('Fees Disabled'))}`;
        button.setAttribute('title', __('Enable industry fee estimation in Configure to calculate fees.'));
        return;
    }
    if (!hasJobs) {
        button.disabled = true;
        button.classList.add('btn-outline-secondary');
        button.innerHTML = `<i class="fas fa-receipt me-1"></i>${escapeHtml(__('No Jobs'))}`;
        button.setAttribute('title', __('No production jobs are currently selected for fee estimation.'));
        return;
    }
    if (!hasEndpoint) {
        button.disabled = true;
        button.classList.add('btn-outline-secondary');
        button.innerHTML = `<i class="fas fa-exclamation-triangle me-1"></i>${escapeHtml(__('Fees API Missing'))}`;
        button.setAttribute('title', __('Industry fee API endpoint is not configured.'));
        return;
    }
    if (CRAFT_INDUSTRY_FEE_STATE.loading) {
        button.disabled = true;
        button.classList.add('btn-warning');
        button.innerHTML = `<span class="spinner-border spinner-border-sm me-1" role="status" aria-hidden="true"></span>${escapeHtml(__('Calculating Fees...'))}`;
        button.setAttribute('title', __('Industry fee calculation is running.'));
        return;
    }

    button.disabled = false;
    button.classList.add('btn-outline-warning');
    if (isCurrent && !hasErrors) {
        button.innerHTML = `<i class="fas fa-sync-alt me-1"></i>${escapeHtml(__('Recalculate Fees'))}`;
        button.setAttribute('title', __('Re-run industry fee calculation for current planner state.'));
        return;
    }
    if (hasErrors && isCurrent) {
        button.innerHTML = `<i class="fas fa-exclamation-triangle me-1"></i>${escapeHtml(__('Retry Fees'))}`;
        button.setAttribute('title', __('Previous industry fee request failed. Click to retry.'));
        return;
    }

    button.innerHTML = `<i class="fas fa-receipt me-1"></i>${escapeHtml(__('Re-calculate taxes'))}`;
    button.setAttribute('title', __('Calculate industry fees for current planner state.'));
}

async function ensureIndustryFeeEstimateUpToDate(options = {}) {
    const force = Boolean(options && options.force);
    const feeContext = getCurrentIndustryFeeContext();
    const feeConfig = feeContext.feeConfig;
    const jobs = feeContext.jobs;
    const signature = feeContext.signature;

    if (!feeConfig.enabled || jobs.length === 0) {
        CRAFT_INDUSTRY_FEE_STATE.signature = signature;
        CRAFT_INDUSTRY_FEE_STATE.loaded = true;
        CRAFT_INDUSTRY_FEE_STATE.loading = false;
        CRAFT_INDUSTRY_FEE_STATE.totalJobCost = 0;
        CRAFT_INDUSTRY_FEE_STATE.totalApiCost = 0;
        CRAFT_INDUSTRY_FEE_STATE.jobs = [];
        CRAFT_INDUSTRY_FEE_STATE.errors = [];
        CRAFT_INDUSTRY_FEE_STATE.lastAttemptAtMs = 0;
        syncIndustryFeeManualControls();
        scheduleCraftUiStateSave();
        return;
    }

    const endpoint = getIndustryFeeApiUrl();
    if (!endpoint) {
        CRAFT_INDUSTRY_FEE_STATE.errors = [{ error: 'industry_fee_endpoint_missing' }];
        syncIndustryFeeManualControls();
        scheduleCraftUiStateSave();
        return;
    }
    if (!force && CRAFT_INDUSTRY_FEE_STATE.loading && CRAFT_INDUSTRY_FEE_STATE.signature === signature) {
        return;
    }
    if (!force && CRAFT_INDUSTRY_FEE_STATE.loaded && CRAFT_INDUSTRY_FEE_STATE.signature === signature) {
        if (!Array.isArray(CRAFT_INDUSTRY_FEE_STATE.errors) || CRAFT_INDUSTRY_FEE_STATE.errors.length === 0) {
            return;
        }
        const nowMs = Date.now();
        const lastAttemptAtMs = Number(CRAFT_INDUSTRY_FEE_STATE.lastAttemptAtMs) || 0;
        if ((nowMs - lastAttemptAtMs) < CRAFT_INDUSTRY_FEE_RETRY_MS) {
            return;
        }
    }
    if (CRAFT_INDUSTRY_FEE_STATE.loaded && CRAFT_INDUSTRY_FEE_STATE.signature === signature && jobs.length === 0) {
        return;
    }

    CRAFT_INDUSTRY_FEE_STATE.loading = true;
    CRAFT_INDUSTRY_FEE_STATE.signature = signature;
    CRAFT_INDUSTRY_FEE_STATE.lastAttemptAtMs = Date.now();
    if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
        window.CraftBP.pushStatus(__('Calculating industry fees...'), 'info');
    }
    syncIndustryFeeManualControls();

    const params = new URLSearchParams();
    params.set(
        'jobs',
        jobs.map((job) => `${job.product_id}:${job.runs}`).join(',')
    );
    if (feeConfig.structure_type_id) {
        params.set('structure_type_id', String(Math.floor(Number(feeConfig.structure_type_id))));
    }
    if (feeConfig.security) {
        params.set('security', String(feeConfig.security).toUpperCase());
    }
    if (feeConfig.system_id) {
        params.set('system_id', String(Math.floor(Number(feeConfig.system_id))));
    }
    if (feeConfig.manufacturing_cost !== null && feeConfig.manufacturing_cost !== undefined) {
        params.set('manufacturing_cost', String(feeConfig.manufacturing_cost));
    }
    if (feeConfig.invention_cost !== null && feeConfig.invention_cost !== undefined) {
        params.set('invention_cost', String(feeConfig.invention_cost));
    }
    if (feeConfig.copying_cost !== null && feeConfig.copying_cost !== undefined) {
        params.set('copying_cost', String(feeConfig.copying_cost));
    }
    if (feeConfig.reaction_cost !== null && feeConfig.reaction_cost !== undefined) {
        params.set('reaction_cost', String(feeConfig.reaction_cost));
    }
    if (feeConfig.facility_tax !== null && feeConfig.facility_tax !== undefined) {
        params.set('facility_tax', String(feeConfig.facility_tax));
    }
    if (feeConfig.system_cost_bonus !== null && feeConfig.system_cost_bonus !== undefined) {
        params.set('system_cost_bonus', String(feeConfig.system_cost_bonus));
    }
    if (feeConfig.alpha) {
        params.set('alpha', 'true');
    }
    if (Array.isArray(feeConfig.rig_ids)) {
        feeConfig.rig_ids.forEach((rigId) => {
            const numericRigId = Number(rigId) || 0;
            if (numericRigId > 0) {
                params.append('rig_id', String(Math.floor(numericRigId)));
            }
        });
    }
    if (feeConfig.extra_params) {
        params.set('extra_params', String(feeConfig.extra_params).trim());
    }
    params.set('_ts', String(Date.now()));

    try {
        const requestUrl = `${endpoint}?${params.toString()}`;
        craftBPDebugLog('[CraftBP] Requesting industry fees', requestUrl);
        const response = await fetch(requestUrl, {
            method: 'GET',
            credentials: 'same-origin',
            cache: 'no-store',
            headers: {
                'X-Requested-With': 'XMLHttpRequest',
            },
        });

        const responseText = await response.text();
        let payload = null;
        try {
            payload = responseText ? JSON.parse(responseText) : {};
        } catch (parseError) {
            const preview = String(responseText || '').slice(0, 220).replace(/\s+/g, ' ').trim();
            throw new Error(
                `Non-JSON response from industry fee endpoint (HTTP ${response.status})${preview ? `: ${preview}` : ''}`
            );
        }
        if (!response.ok) {
            const errorMessage = String(payload?.error || payload?.message || `HTTP ${response.status}`).trim();
            throw new Error(errorMessage || `HTTP ${response.status}`);
        }

        CRAFT_INDUSTRY_FEE_STATE.loaded = true;
        CRAFT_INDUSTRY_FEE_STATE.totalJobCost = Math.max(0, Number(payload?.total_job_cost) || 0);
        CRAFT_INDUSTRY_FEE_STATE.totalApiCost = Math.max(0, Number(payload?.total_api_cost) || 0);
        CRAFT_INDUSTRY_FEE_STATE.jobs = Array.isArray(payload?.jobs) ? payload.jobs : [];
        CRAFT_INDUSTRY_FEE_STATE.errors = Array.isArray(payload?.errors) ? payload.errors : [];
        if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
            const jobCount = Array.isArray(CRAFT_INDUSTRY_FEE_STATE.jobs)
                ? CRAFT_INDUSTRY_FEE_STATE.jobs.length
                : 0;
            const errorCount = Array.isArray(CRAFT_INDUSTRY_FEE_STATE.errors)
                ? CRAFT_INDUSTRY_FEE_STATE.errors.length
                : 0;
            if (errorCount > 0) {
                window.CraftBP.pushStatus(
                    __(`Industry fee request returned ${errorCount} error(s).`),
                    'warning'
                );
            } else if (jobCount > 0) {
                window.CraftBP.pushStatus(
                    __(`Industry fees calculated for ${jobCount} item(s).`),
                    'success'
                );
            } else {
                window.CraftBP.pushStatus(
                    __('Industry fee request returned no job rows.'),
                    'warning'
                );
            }
        }
    } catch (error) {
        console.error('[CraftBP] Failed loading industry fee estimate', error);
        CRAFT_INDUSTRY_FEE_STATE.loaded = true;
        CRAFT_INDUSTRY_FEE_STATE.totalJobCost = 0;
        CRAFT_INDUSTRY_FEE_STATE.totalApiCost = 0;
        CRAFT_INDUSTRY_FEE_STATE.jobs = [];
        CRAFT_INDUSTRY_FEE_STATE.errors = [{ error: String(error && error.message ? error.message : error) }];
        if (window.CraftBP && typeof window.CraftBP.pushStatus === 'function') {
            window.CraftBP.pushStatus(
                String(error && error.message ? error.message : __('Industry fee request failed.')),
                'danger'
            );
        }
    } finally {
        CRAFT_INDUSTRY_FEE_STATE.loading = false;
        syncIndustryFeeManualControls();
        if (typeof recalcFinancials === 'function') {
            recalcFinancials();
        }
        scheduleCraftUiStateSave();
    }
}

/**
 * Format a number as a price with ISK suffix
 * @param {number} num - The number to format
 * @returns {string} Formatted price string
 */
function formatPrice(num) {
    return num.toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2}) + ' ISK';
}

/**
 * Format a number with thousand separators
 * @param {number} num - The number to format
 * @returns {string} Formatted number string
 */
function formatNumber(num) {
    return num.toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
}

function normalizeManualFinancialStateItem(item) {
    const typeId = Number(item?.typeId ?? item?.type_id) || 0;
    if (!typeId) {
        return null;
    }

    const quantity = Math.max(
        0,
        Math.ceil(Number(item?.quantity ?? item?.requiredQuantity ?? item?.qty ?? 0) || 0)
    );
    const typeName = String(item?.typeName || item?.type_name || item?.name || '').trim();
    if (!typeName || quantity <= 0) {
        return null;
    }

    const parsedRealPrice = parseCraftPriceInputValue(item?.realPrice ?? '0');
    const parsedFuzzworkPrice = parseCraftPriceInputValue(item?.fuzzworkPrice ?? item?.fuzzPrice ?? '0');

    return {
        typeId,
        typeName,
        quantity,
        marketGroup: String(item?.marketGroup || item?.market_group || '').trim(),
        rowKind: 'material',
        rowKey: String(item?.rowKey || `manual-material:${typeId}`),
        isManualFinancial: true,
        realPrice: Number.isFinite(parsedRealPrice) && parsedRealPrice > 0 ? parsedRealPrice : 0,
        fuzzworkPrice: Number.isFinite(parsedFuzzworkPrice) && parsedFuzzworkPrice > 0 ? parsedFuzzworkPrice : 0,
    };
}

function upsertManualFinancialStateItem(item) {
    const normalizedItem = normalizeManualFinancialStateItem(item);
    if (!normalizedItem) {
        return null;
    }
    CRAFT_MANUAL_FINANCIAL_STATE.itemsByRowKey.set(normalizedItem.rowKey, normalizedItem);
    return normalizedItem;
}

function removeManualFinancialStateItemsByTypeIds(typeIds) {
    const normalizedTypeIds = new Set(
        (Array.isArray(typeIds) ? typeIds : [])
            .map((typeId) => Number(typeId) || 0)
            .filter((typeId) => typeId > 0)
    );
    if (normalizedTypeIds.size === 0) {
        return;
    }

    Array.from(CRAFT_MANUAL_FINANCIAL_STATE.itemsByRowKey.entries()).forEach(([rowKey, item]) => {
        const typeId = Number(item?.typeId ?? item?.type_id) || 0;
        if (normalizedTypeIds.has(typeId)) {
            CRAFT_MANUAL_FINANCIAL_STATE.itemsByRowKey.delete(rowKey);
        }
    });
}

function excludeBaseFinancialTypeIds(typeIds) {
    (Array.isArray(typeIds) ? typeIds : []).forEach((typeId) => {
        const numericTypeId = Number(typeId) || 0;
        if (numericTypeId > 0) {
            CRAFT_MANUAL_FINANCIAL_STATE.excludedTypeIds.add(numericTypeId);
        }
    });
}

function getManualFinancialStateItems() {
    return Array.from(CRAFT_MANUAL_FINANCIAL_STATE.itemsByRowKey.values());
}

function syncManualFinancialStateFromDom() {
    const financialBody = document.getElementById('financialItemsBody');
    if (!financialBody) {
        return;
    }

    financialBody.querySelectorAll('tr[data-manual-financial="true"][data-type-id]').forEach((row) => {
        const typeId = Number(row.getAttribute('data-type-id')) || 0;
        if (!typeId) {
            return;
        }

        const qtyElement = row.querySelector('.craft-financial-qty-cell') || row.querySelector('[data-qty]');
        const requiredQuantity = Math.max(
            0,
            Math.ceil(
                Number(qtyElement?.getAttribute('data-qty-required') ?? qtyElement?.dataset?.qtyRequired ?? qtyElement?.getAttribute('data-qty') ?? 0) || 0
            )
        );
        if (requiredQuantity <= 0) {
            return;
        }

        const nameElement = row.querySelector('.craft-planner-item-name');
        const fallbackCell = row.querySelector('td');
        const typeName = String(nameElement?.textContent || fallbackCell?.textContent || '').trim();
        if (!typeName) {
            return;
        }

        const realInput = row.querySelector('.real-price');
        const fuzzInput = row.querySelector('.fuzzwork-price');
        const rowKey = String(row.getAttribute('data-row-key') || `manual-material:${typeId}`);

        upsertManualFinancialStateItem({
            typeId,
            typeName,
            quantity: requiredQuantity,
            rowKey,
            realPrice: realInput?.value || 0,
            fuzzworkPrice: fuzzInput?.value || 0,
        });
    });
}

/**
 * Recalculate financial totals
 */
function recalcFinancials() {
    let costTotal = 0;
    let revTotal = 0;
    let shippingFeeTotal = 0;

    // Owned coverage is decided once, by the allocation engine, and baked into
    // each row's data-qty-required / data-qty-pay / data-qty-owned by
    // updateFinancialTabFromState(). Re-deriving it here would subtract twice.

    document.querySelectorAll('#financialItemsBody tr').forEach(tr => {
        const qtyCell = tr.querySelector('.craft-financial-qty-cell') || tr.querySelector('[data-qty]');
        if (!qtyCell) {
            return;
        }

        let rawQty = null;
        if (typeof qtyCell.getAttribute === 'function') {
            rawQty = qtyCell.getAttribute('data-qty');
        }
        if ((rawQty === null || rawQty === undefined || rawQty === '') && qtyCell.dataset) {
            rawQty = qtyCell.dataset.qty;
        }
        if (rawQty === null || rawQty === undefined || rawQty === '') {
            return;
        }

        const qty = Math.max(0, Math.ceil(parseFloat(rawQty))) || 0;
        const costInput = tr.querySelector('.real-price');
        const revInput = tr.querySelector('.sale-price-unit');

        if (costInput) {
            const typeId = Number(tr.getAttribute('data-type-id')) || 0;
            const rowKind = String(tr.getAttribute('data-row-kind') || 'material').toLowerCase();
            const presetRequired = Number(qtyCell?.dataset?.qtyRequired);
            const presetPayable = Number(qtyCell?.dataset?.qtyPay);
            const presetOwned = Number(qtyCell?.dataset?.qtyOwned || 0);

            const requiredQty = Number.isFinite(presetRequired)
                ? Math.max(0, Math.ceil(presetRequired))
                : qty;
            const payableQty = Number.isFinite(presetPayable)
                ? Math.max(0, Math.ceil(presetPayable))
                : qty;
            const ownedApplied = Number.isFinite(presetOwned)
                ? Math.max(0, Math.ceil(presetOwned))
                : Math.max(0, requiredQty - payableQty);

            let ownedNoteEl = tr.querySelector('.financial-owned-note');
            if (!ownedNoteEl) {
                const qtyCellContainer = qtyCell.closest('td');
                if (qtyCellContainer) {
                    ownedNoteEl = document.createElement('div');
                    ownedNoteEl.className = 'text-muted text-xs mt-1 financial-owned-note d-none';
                    qtyCellContainer.appendChild(ownedNoteEl);
                }
            }
            if (ownedNoteEl) {
                if (ownedApplied > 0 && rowKind !== 'bpc') {
                    ownedNoteEl.classList.remove('d-none');
                    ownedNoteEl.textContent = `${__('Owned')}: ${formatInteger(ownedApplied)} / ${__('Need')}: ${formatInteger(requiredQty)}`;
                } else {
                    ownedNoteEl.classList.add('d-none');
                    ownedNoteEl.textContent = '';
                }
            }

            let unitCost = 0;
            if (tr.id === 'shippingCostRow') {
                unitCost = getEffectiveImportFeesCost();
            } else {
                unitCost = getCraftPriceInputValue(costInput);

                // If real price is 0, fall back to fuzzwork.
                if (unitCost <= 0) {
                    if (window.SimulationAPI && typeof window.SimulationAPI.getPrice === 'function' && typeId) {
                        const info = window.SimulationAPI.getPrice(typeId, 'buy');
                        unitCost = info && typeof info.value === 'number' ? info.value : 0;
                    } else {
                        const fuzzInp = tr.querySelector('.fuzzwork-price');
                        unitCost = getCraftPriceInputValue(fuzzInp);
                    }
                }
            }

            const cost = unitCost * payableQty;
            const totalCostEl = tr.querySelector('.total-cost');
            if (totalCostEl) {
                totalCostEl.textContent = formatPrice(cost);
            }
            if (tr.id === 'shippingCostRow') {
                shippingFeeTotal = cost;
            }
            costTotal += cost;
        }

        if (revInput) {
            const rev = getCraftPriceInputValue(revInput) * qty;
            const totalRevenueEl = tr.querySelector('.total-revenue');
            if (totalRevenueEl) {
                totalRevenueEl.textContent = formatPrice(rev);
            }
            revTotal += rev;
        }
    });

    // Credit any craft-cycle surplus (extra produced due to cycle rounding).
    // IMPORTANT: This must depend on the current Buy/Prod switches.
    // We therefore compute cycles from SimulationAPI state when available.
    let surplusRevenue = 0;
    try {
        const productTypeId = Number(CRAFT_BP.productTypeId) || 0;

        if (window.SimulationAPI && typeof window.SimulationAPI.getPrice === 'function') {
            const cycles = (typeof window.SimulationAPI.getProductionCycles === 'function')
                ? window.SimulationAPI.getProductionCycles()
                : [];

            if (Array.isArray(cycles) && cycles.length) {
                cycles.forEach(entry => {
                    const typeId = Number(entry.typeId || entry.type_id || 0) || 0;
                    const surplusQty = Number(entry.surplus) || 0;
                    if (!typeId || surplusQty <= 0) return;
                    if (productTypeId && typeId === productTypeId) return;

                    const priceInfo = window.SimulationAPI.getPrice(typeId, 'sale');
                    const unitPrice = priceInfo && typeof priceInfo.value === 'number' ? priceInfo.value : 0;
                    if (unitPrice > 0) {
                        surplusRevenue += unitPrice * surplusQty;
                    }
                });
            } else {
                // Fallback for older payloads (static). Note: does NOT reflect switch state.
                const cyclesSummary = window.BLUEPRINT_DATA?.craft_cycles_summary || {};
                Object.keys(cyclesSummary).forEach(key => {
                    const entry = cyclesSummary[key] || {};
                    const typeId = Number(entry.type_id || key) || 0;
                    const surplusQty = Number(entry.surplus) || 0;
                    if (!typeId || surplusQty <= 0) return;
                    if (productTypeId && typeId === productTypeId) return;

                    const priceInfo = window.SimulationAPI.getPrice(typeId, 'sale');
                    const unitPrice = priceInfo && typeof priceInfo.value === 'number' ? priceInfo.value : 0;
                    if (unitPrice > 0) {
                        surplusRevenue += unitPrice * surplusQty;
                    }
                });
            }
        }
    } catch (e) {
        console.warn('Unable to compute surplus revenue credit:', e);
    }

    const surplusWrapperEl = document.getElementById('financialSurplusWrapper');
    const surplusValueEl = document.getElementById('financialSummarySurplus');
    if (surplusValueEl) {
        surplusValueEl.textContent = formatPrice(surplusRevenue);
    }
    if (surplusWrapperEl) {
        surplusWrapperEl.classList.toggle('d-none', !(surplusRevenue > 0));
    }

    const industryFeeContext = getCurrentIndustryFeeContext();
    const industryFeeTotal = getIndustryFeeTotalCost(industryFeeContext);
    const industryFeesCurrent = isIndustryFeeEstimateCurrent(industryFeeContext);
    const costTotalWithFees = costTotal + industryFeeTotal;
    const profit = revTotal - costTotalWithFees;
    // Margin = profit / revenue (not markup on cost).
    const marginValue = revTotal > 0 ? (profit / revTotal) * 100 : 0;
    const marginText = marginValue.toFixed(1);

    const grandTotalIndustryFeeEl = document.querySelector('.grand-total-industry-fee');
    const grandTotalShippingEl = document.querySelector('.grand-total-shipping');
    const grandTotalCostEl = document.querySelector('.grand-total-cost');
    const grandTotalRevEl = document.querySelector('.grand-total-rev');
    const profitEl = document.querySelector('.profit');
    const profitPctEl = document.querySelector('.profit-pct');
    const netProfitRowEl = document.getElementById('netProfitRow');

    if (grandTotalIndustryFeeEl) {
        grandTotalIndustryFeeEl.textContent = formatPrice(industryFeeTotal);
    }

    if (grandTotalShippingEl) {
        const hasSelectedRoute = Boolean(getSelectedImportFeesRoute());
        grandTotalShippingEl.textContent = formatPrice(hasSelectedRoute ? shippingFeeTotal : 0);
    }

    if (grandTotalCostEl) {
        grandTotalCostEl.textContent = formatPrice(costTotal);
    }

    if (grandTotalRevEl) {
        grandTotalRevEl.textContent = formatPrice(revTotal);
    }

    if (profitEl && profitEl.childNodes.length > 0) {
        profitEl.childNodes[0].textContent = formatPrice(profit) + ' ';
        profitEl.classList.remove('text-success', 'text-danger');
        profitEl.classList.add(profit >= 0 ? 'text-success' : 'text-danger');
        if (profitPctEl) {
            profitPctEl.textContent = `(${marginText}%)`;
        }
    }

    if (netProfitRowEl) {
        netProfitRowEl.classList.remove('table-success', 'table-danger', 'table-primary');
        netProfitRowEl.classList.add(profit >= 0 ? 'table-success' : 'table-danger');
    }

    const summaryCostEl = document.getElementById('financialSummaryCost');
    if (summaryCostEl) {
        summaryCostEl.textContent = formatPrice(costTotalWithFees);
    }

    const summaryRevenueEl = document.getElementById('financialSummaryRevenue');
    if (summaryRevenueEl) {
        summaryRevenueEl.textContent = formatPrice(revTotal);
    }

    const summaryProfitEl = document.getElementById('financialSummaryProfit');
    if (summaryProfitEl) {
        summaryProfitEl.textContent = formatPrice(profit);
        summaryProfitEl.classList.remove('text-success', 'text-danger');
        summaryProfitEl.classList.add(profit >= 0 ? 'text-success' : 'text-danger');
    }

    const summaryIndustryFeesEl = document.getElementById('financialSummaryIndustryFees');
    if (summaryIndustryFeesEl) {
        summaryIndustryFeesEl.textContent = formatPrice(industryFeeTotal);
        const hasFeeErrors = industryFeesCurrent
            && Array.isArray(CRAFT_INDUSTRY_FEE_STATE.errors)
            && CRAFT_INDUSTRY_FEE_STATE.errors.length > 0;
        const isStaleManual = Boolean(industryFeeContext?.feeConfig?.enabled)
            && Array.isArray(industryFeeContext?.jobs)
            && industryFeeContext.jobs.length > 0
            && !industryFeesCurrent
            && !CRAFT_INDUSTRY_FEE_STATE.loading;
        summaryIndustryFeesEl.classList.toggle('text-danger', hasFeeErrors);
        summaryIndustryFeesEl.classList.toggle('text-body-secondary', isStaleManual);
        if (hasFeeErrors) {
            const errorPreview = String(
                CRAFT_INDUSTRY_FEE_STATE.errors
                    .map((row) => row?.error || '')
                    .filter(Boolean)
                    .join('; ')
            ).slice(0, 240);
            summaryIndustryFeesEl.setAttribute('title', errorPreview || 'Industry fee lookup error');
        } else if (CRAFT_INDUSTRY_FEE_STATE.loading) {
            summaryIndustryFeesEl.setAttribute('title', __('Industry fee calculation in progress...'));
        } else if (isStaleManual) {
            summaryIndustryFeesEl.setAttribute('title', __('Industry fees are not calculated for this configuration. Click "Re-calculate taxes".'));
        } else {
            summaryIndustryFeesEl.removeAttribute('title');
        }
    }

    const summaryShippingFeeEl = document.getElementById('financialSummaryShippingFee');
    if (summaryShippingFeeEl) {
        const hasSelectedRoute = Boolean(getSelectedImportFeesRoute());
        summaryShippingFeeEl.textContent = formatPrice(hasSelectedRoute ? shippingFeeTotal : 0);
    }

    const summaryMarginEl = document.getElementById('financialSummaryMargin');
    if (summaryMarginEl) {
        summaryMarginEl.textContent = `${marginText}%`;
        summaryMarginEl.classList.remove('bg-success-subtle', 'text-success-emphasis', 'bg-danger-subtle', 'text-danger-emphasis');
        if (profit >= 0) {
            summaryMarginEl.classList.add('bg-success-subtle', 'text-success-emphasis');
        } else {
            summaryMarginEl.classList.add('bg-danger-subtle', 'text-danger-emphasis');
        }
    }

    const summaryUpdatedEl = document.getElementById('financialSummaryUpdated');
    const heroProfitEl = document.getElementById('heroProfit');
    const heroMarginEl = document.getElementById('heroMargin');
    const heroUpdatedEl = document.getElementById('heroUpdated');
    const quickProfitEl = document.getElementById('quickProfit');
    const quickMarginEl = document.getElementById('quickMargin');

    if (heroProfitEl) {
        heroProfitEl.textContent = formatPrice(profit);
        const profitCard = heroProfitEl.closest('.hero-kpi');
        if (profitCard) {
            profitCard.classList.toggle('negative', profit < 0);
            profitCard.classList.toggle('positive', profit >= 0);
        }
    }

    if (quickProfitEl) {
        quickProfitEl.textContent = formatPrice(profit);
        quickProfitEl.classList.remove('text-success', 'text-danger');
        quickProfitEl.classList.add(profit >= 0 ? 'text-success' : 'text-danger');
    }

    if (heroMarginEl) {
        heroMarginEl.textContent = `${marginText}%`;
        const marginCard = heroMarginEl.closest('.hero-kpi');
        if (marginCard) {
            marginCard.classList.toggle('negative', marginValue < 0);
            marginCard.classList.toggle('positive', marginValue >= 0);
        }
    }

    if (quickMarginEl) {
        quickMarginEl.textContent = `${marginText}%`;
    }

    const now = new Date();
    const formattedTime = now.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });

    if (summaryUpdatedEl) {
        summaryUpdatedEl.textContent = formattedTime;
        summaryUpdatedEl.setAttribute('title', now.toLocaleString());
    }

    if (heroUpdatedEl) {
        heroUpdatedEl.textContent = formattedTime;
        heroUpdatedEl.setAttribute('title', now.toLocaleString());
    }

    if (typeof renderPerProductBreakdown === 'function') {
        renderPerProductBreakdown();
    }
}

/**
 * Batch fetch prices from Fuzzwork API
 * @param {Array} typeIds - Array of EVE type IDs
 * @returns {Promise<Object>} Promise resolving to price data
 */
async function fetchAllPrices(typeIds) {
    const ids = Array.isArray(typeIds) ? typeIds : [];
    const numericIds = ids
        .map(id => String(id).trim())
        .filter(Boolean)
        .filter(id => /^\d+$/.test(id));
    const uniqueTypeIds = [...new Set(numericIds)];

    if (uniqueTypeIds.length === 0) {
        console.warn('fetchAllPrices called without valid type IDs');
        return {};
    }

    if (!CRAFT_BP.fuzzworkUrl) {
        const fallbackUrl = window.BLUEPRINT_DATA?.fuzzwork_price_url;
        if (fallbackUrl) {
            CRAFT_BP.fuzzworkUrl = fallbackUrl;
        }
    }

    const baseUrl = CRAFT_BP.fuzzworkUrl;
    if (!baseUrl) {
        console.error('No Fuzzwork URL configured; skipping price fetch.');
        return {};
    }

    const separator = baseUrl.includes('?') ? '&' : '?';
    const requestUrl = `${baseUrl}${separator}type_id=${uniqueTypeIds.join(',')}`;

    try {
        craftBPDebugLog('[CraftBP] Loading Fuzzwork prices from', requestUrl);
        const resp = await fetch(requestUrl, { credentials: 'same-origin' });
        if (!resp.ok) {
            console.error('Fuzzwork price request failed:', resp.status, resp.statusText);
            try {
                const errorPayload = await resp.json();
                console.error('Fuzzwork response body:', errorPayload);
            } catch (jsonErr) {
                console.error('Unable to parse error response JSON', jsonErr);
            }
            return {};
        }
        const data = await resp.json();
        craftBPDebugLog('[CraftBP] Fuzzwork prices received', data);
        return data;
    } catch (e) {
        console.error('Error fetching prices from Fuzzwork, URL:', requestUrl, e);
        return {};
    }
}

async function fetchFuzzworkAggregates(typeIds) {
    const ids = Array.isArray(typeIds) ? typeIds : [];
    const numericIds = ids
        .map(id => String(id).trim())
        .filter(Boolean)
        .filter(id => /^\d+$/.test(id));
    const uniqueTypeIds = [...new Set(numericIds)];

    if (uniqueTypeIds.length === 0) {
        return {};
    }

    if (!CRAFT_BP.fuzzworkUrl) {
        const fallbackUrl = window.BLUEPRINT_DATA?.fuzzwork_price_url;
        if (fallbackUrl) {
            CRAFT_BP.fuzzworkUrl = fallbackUrl;
        }
    }

    const baseUrl = CRAFT_BP.fuzzworkUrl;
    if (!baseUrl) {
        console.error('No Fuzzwork URL configured; skipping aggregates fetch.');
        return {};
    }

    const separator = baseUrl.includes('?') ? '&' : '?';
    const requestUrl = `${baseUrl}${separator}type_id=${uniqueTypeIds.join(',')}&full=1`;

    try {
        craftBPDebugLog('[CraftBP] Loading Fuzzwork aggregates from', requestUrl);
        const resp = await fetch(requestUrl, { credentials: 'same-origin' });
        if (!resp.ok) {
            console.error('Fuzzwork aggregates request failed:', resp.status, resp.statusText);
            return {};
        }
        const data = await resp.json();
        craftBPDebugLog('[CraftBP] Fuzzwork aggregates received', data);
        return data && typeof data === 'object' ? data : {};
    } catch (e) {
        console.error('Error fetching aggregates from Fuzzwork, URL:', requestUrl, e);
        return {};
    }
}

function flattenFuzzworkEntry(entry) {
    const flat = {};
    if (!entry || typeof entry !== 'object') return flat;

    Object.keys(entry).forEach(k => {
        const v = entry[k];
        if (v && typeof v === 'object' && !Array.isArray(v)) {
            Object.keys(v).forEach(sub => {
                flat[`${k}.${sub}`] = v[sub];
            });
        } else {
            flat[k] = v;
        }
    });

    return flat;
}

function sortFuzzworkColumnKeys(keys) {
    const groupOrder = ['buy', 'sell'];
    const subOrder = ['volume', 'min', 'max', 'avg', 'median', 'percentile', 'wavg', 'stddev'];

    function keyRank(k) {
        const parts = String(k).split('.');
        const group = parts[0] || '';
        const sub = parts[1] || '';

        const gIdx = groupOrder.includes(group) ? groupOrder.indexOf(group) : groupOrder.length;
        const sIdx = subOrder.includes(sub) ? subOrder.indexOf(sub) : subOrder.length;

        return { gIdx, sIdx, group, sub, full: k };
    }

    return [...keys]
        .map(k => ({ k, r: keyRank(k) }))
        .sort((a, b) => {
            if (a.r.gIdx !== b.r.gIdx) return a.r.gIdx - b.r.gIdx;
            if (a.r.group !== b.r.group) return a.r.group.localeCompare(b.r.group);
            if (a.r.sIdx !== b.r.sIdx) return a.r.sIdx - b.r.sIdx;
            if (a.r.sub !== b.r.sub) return a.r.sub.localeCompare(b.r.sub);
            return a.r.full.localeCompare(b.r.full);
        })
        .map(x => x.k);
}

/**
 * Populate price inputs with fetched data
 * @param {Array} allInputs - Array of input elements
 * @param {Object} prices - Price data from API
 */
function populatePrices(allInputs, prices) {
    // Populate all material and sale price inputs
    allInputs.forEach(inp => {
        const tid = inp.getAttribute('data-type-id');
        const rowKind = String(inp.closest('tr')?.getAttribute('data-row-kind') || '').trim().toLowerCase();
        if (rowKind === 'bpc') {
            setCraftPriceInputValue(inp, 0);
            inp.classList.remove('bg-warning', 'border-warning');
            inp.removeAttribute('title');
            if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function' && tid) {
                window.SimulationAPI.setPrice(tid, 'fuzzwork', 0);
            }
            return;
        }

        const raw = prices[tid] ?? prices[String(parseInt(tid, 10))];
        let price = raw != null ? parseFloat(raw) : NaN;
        if (isNaN(price)) price = 0;

        setCraftPriceInputValue(inp, price);

        if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function') {
            window.SimulationAPI.setPrice(tid, 'fuzzwork', price);
        }

        if (price <= 0) {
            inp.classList.add('bg-warning', 'border-warning');
            inp.setAttribute('title', __('Price not available (Fuzzwork)'));
        } else {
            inp.classList.remove('bg-warning', 'border-warning');
            inp.removeAttribute('title');
        }
    });

    // Override final product sale prices using their true type_ids
    const allBasketProducts = typeof getBasketProducts === 'function' ? getBasketProducts() : [];
    const basketTypeIds = new Set();
    allBasketProducts.forEach(prod => {
        const prodTypeId = Number(prod.product_type_id || prod.type_id || 0);
        if (prodTypeId > 0) basketTypeIds.add(prodTypeId);
    });
    if (CRAFT_BP.productTypeId) {
        basketTypeIds.add(Number(CRAFT_BP.productTypeId));
    }

    basketTypeIds.forEach(prodTypeId => {
        const finalKey = String(prodTypeId);
        const rawFinal = prices[finalKey] ?? prices[String(parseInt(finalKey, 10))];
        let finalPrice = rawFinal != null ? parseFloat(rawFinal) : NaN;
        if (isNaN(finalPrice)) finalPrice = 0;

        const saleSelector = `.sale-price-unit[data-type-id="${finalKey}"]`;
        const saleInputs = document.querySelectorAll(saleSelector);
        saleInputs.forEach(saleInput => {
            if (saleInput.dataset.userModified !== 'true') {
                setCraftPriceInputValue(saleInput, finalPrice);
                updatePriceInputManualState(saleInput, false);
            }
            if (finalPrice <= 0) {
                saleInput.classList.add('bg-warning', 'border-warning');
                saleInput.setAttribute('title', __('Price not available (Fuzzwork)'));
            } else {
                saleInput.classList.remove('bg-warning', 'border-warning');
                saleInput.removeAttribute('title');
            }
        });

        const fuzzSelector = `.fuzzwork-price[data-type-id="${finalKey}"]`;
        const fuzzInputs = document.querySelectorAll(fuzzSelector);
        fuzzInputs.forEach(fuzzInput => {
            setCraftPriceInputValue(fuzzInput, finalPrice);
            if (finalPrice <= 0) {
                fuzzInput.classList.add('bg-warning', 'border-warning');
                fuzzInput.setAttribute('title', __('Price not available (Fuzzwork)'));
            } else {
                fuzzInput.classList.remove('bg-warning', 'border-warning');
                fuzzInput.removeAttribute('title');
            }
        });

        if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function') {
            const firstSaleInput = document.querySelector(saleSelector);
            const salePriceForState = (firstSaleInput && firstSaleInput.dataset.userModified === 'true')
                ? getCraftPriceInputValue(firstSaleInput)
                : finalPrice;
            window.SimulationAPI.setPrice(prodTypeId, 'sale', salePriceForState);
            window.SimulationAPI.setPrice(prodTypeId, 'fuzzwork', finalPrice);
        }
    });
}

/**
 * Flag an Estimate input whose value is a derived fallback, not a market price.
 *
 * Capital ships often have no usable market price; the server supplies a
 * derived estimate plus its provenance. Say so on the cell rather than letting
 * it read as a market figure.
 */
function applyDerivedEstimateMarker(input, typeId) {
    if (!input) {
        return;
    }
    const api = window.SimulationAPI;
    const meta = (api && typeof api.getPriceEstimateMeta === 'function')
        ? api.getPriceEstimateMeta(typeId)
        : null;
    // Auto estimates come from the blueprint's material costs; when the hull
    // needs a bought copy, public BPC contract prices are included too.
    let sourceLabel = __('derived from blueprint and material costs');
    if (meta && meta.source === 'capital_manual') {
        sourceLabel = __('set by an administrator');
    } else if (meta && meta.contractCount > 0) {
        sourceLabel = `${__('derived from blueprint material costs plus public BPC contract prices')}, ${meta.contractCount} ${__('contracts')}`;
    }
    const age = meta && meta.updatedAt
        ? ` ${__('Last calculated')}: ${formatIsoDateTime(meta.updatedAt)}.`
        : ` ${__('No calculation timestamp is recorded for this value.')}`;
    input.classList.add('craft-price-derived-estimate');
    input.setAttribute(
        'title',
        `${__('No market price for this item. This is an estimate')} (${sourceLabel}).${age}`
    );
}

function buildFinancialRow(item, pricesMap) {
    const rowKind = String(item.rowKind || 'material').toLowerCase() === 'bpc' ? 'bpc' : 'material';
    const rowKey = String(item.rowKey || `${rowKind}:${item.typeId}`);
    const isBpc = rowKind === 'bpc';
    const isManualFinancial = item.isManualFinancial === true;
    const imagePath = isBpc ? 'bp' : 'icon';
    const itemTypeName = String(item.typeName || item.name || item.type_id || item.typeId || '');
    const rowTagHtml = isBpc
        ? `<span class="badge bg-warning-subtle text-warning-emphasis border border-warning-subtle ms-2 craft-row-kind-marker">${escapeHtml(__('BPC'))}</span>`
        : '<span class="craft-row-kind-marker d-none"></span>';
    const qtyBadgeClass = isBpc ? 'bg-warning text-dark' : 'bg-primary text-white';
    const fixedUnitPrice = Number(item.unitPrice);
    const hasFixedUnitPrice = Number.isFinite(fixedUnitPrice) && fixedUnitPrice > 0;
    const seededRealPrice = Number(item.realPrice);
    const hasSeededRealPrice = Number.isFinite(seededRealPrice) && seededRealPrice > 0;
    const seededFuzzPrice = Number(item.fuzzworkPrice ?? item.fuzzPrice);
    const hasSeededFuzzPrice = Number.isFinite(seededFuzzPrice) && seededFuzzPrice > 0;
    const requiredQty = Math.max(0, Math.ceil(Number(item.requiredQuantity ?? item.quantity) || 0));
    const ownedQty = Math.max(0, Math.ceil(Number(item.ownedQuantity) || 0));
    const payableQty = Math.max(0, Math.ceil(Number(item.quantity) || 0));
    const showOwnedNote = !isBpc && ownedQty > 0;

    const row = document.createElement('tr');
    row.setAttribute('data-type-id', String(item.typeId));
    row.setAttribute('data-row-kind', rowKind);
    row.setAttribute('data-row-key', rowKey);
    row.setAttribute('data-manual-financial', isManualFinancial ? 'true' : 'false');
    row.classList.toggle('table-warning', isBpc);

    row.innerHTML = `
        <td class="fw-semibold">
            <div class="d-flex align-items-center gap-2 craft-planner-item-flex">
                <img src="https://images.evetech.net/types/${item.typeId}/${imagePath}?size=32" alt="${escapeHtml(itemTypeName)}" class="eve-type-icon eve-type-icon--28" onerror="this.style.display='none';">
                <span class="craft-planner-item-name-wrap">
                    <span class="badge bg-info-subtle text-info-emphasis px-2 py-1 craft-planner-item-name">${escapeHtml(itemTypeName)}</span>${rowTagHtml}
                </span>
            </div>
        </td>
        <td class="text-end text-xs craft-financial-qty-cell" data-qty="${payableQty}" data-qty-pay="${payableQty}" data-qty-required="${requiredQty}" data-qty-owned="${ownedQty}">
            <span class="badge ${qtyBadgeClass}">${formatInteger(payableQty)}</span>
            <div class="text-muted text-xs mt-1 financial-owned-note ${showOwnedNote ? '' : 'd-none'}">
                ${escapeHtml(__('Owned'))}: ${formatInteger(ownedQty)} / ${escapeHtml(__('Need'))}: ${formatInteger(requiredQty)}
            </div>
        </td>
        <td class="text-end">
            <input type="text" inputmode="decimal" class="form-control form-control-sm fuzzwork-price text-end bg-light" data-type-id="${item.typeId}" value="0.00" readonly>
        </td>
        <td class="text-end">
            <input type="text" inputmode="decimal" class="form-control form-control-sm real-price text-end" data-type-id="${item.typeId}" value="0.00">
        </td>
        <td class="text-end text-xs total-cost fw-semibold">0</td>
        <td class="text-center text-xs craft-buyback-cell">
            <span class="craft-buyback-slot d-inline-flex flex-wrap gap-1 justify-content-center" data-export-ignore title="${escapeHtml(__('Not currently stocked in Material Exchange'))}">—</span>
        </td>
    `;

    const fuzzInput = row.querySelector('.fuzzwork-price');
    const realInput = row.querySelector('.real-price');
    bindCraftPriceInputFormatting(fuzzInput);
    bindCraftPriceInputFormatting(realInput);

    const priceEntry = isBpc ? {} : (pricesMap.get(item.typeId) || {});
    // When there is no market price, fall back to a derived estimate (capital
    // ships have no usable market). Marked so the Estimate column does not
    // present a derived number as if it came from the market.
    const marketPrice = isBpc ? 0 : Number(priceEntry.fuzzwork || 0);
    const derivedEstimate = isBpc ? 0 : Number(priceEntry.estimate || 0);
    const usesDerivedEstimate = marketPrice <= 0 && derivedEstimate > 0;
    const fuzzPrice = usesDerivedEstimate ? derivedEstimate : marketPrice;
    const realPrice = isBpc ? 0 : Number(priceEntry.real || 0);

    if (usesDerivedEstimate) {
        applyDerivedEstimateMarker(fuzzInput, item.typeId);
    }

    if (isBpc) {
        setCraftPriceInputValue(fuzzInput, 0);
        fuzzInput.classList.remove('bg-warning', 'border-warning');
        fuzzInput.removeAttribute('title');
        if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function') {
            window.SimulationAPI.setPrice(item.typeId, 'fuzzwork', 0);
        }
    } else {
        const effectiveFuzzPrice = hasSeededFuzzPrice ? seededFuzzPrice : fuzzPrice;
        setCraftPriceInputValue(fuzzInput, effectiveFuzzPrice);
        if (effectiveFuzzPrice <= 0) {
            fuzzInput.classList.add('bg-warning', 'border-warning');
            fuzzInput.setAttribute('title', __('Price not available (Fuzzwork)'));
        } else {
            fuzzInput.classList.remove('bg-warning', 'border-warning');
            fuzzInput.removeAttribute('title');
        }
    }

    if (realPrice > 0) {
        setCraftPriceInputValue(realInput, realPrice);
        updatePriceInputManualState(realInput, true);
    } else if (hasSeededRealPrice) {
        setCraftPriceInputValue(realInput, seededRealPrice);
        updatePriceInputManualState(realInput, true);
    } else {
        setCraftPriceInputValue(realInput, 0);
        updatePriceInputManualState(realInput, false);
    }

    if (hasFixedUnitPrice) {
        setCraftPriceInputValue(realInput, fixedUnitPrice);
        realInput.readOnly = true;
        realInput.classList.add('readonly');
        realInput.dataset.fixedPrice = 'true';
        updatePriceInputManualState(realInput, true);
    } else {
        realInput.readOnly = false;
        realInput.classList.remove('readonly');
        realInput.dataset.fixedPrice = 'false';
    }

    if (realInput.dataset.fixedPrice !== 'true') {
        attachPriceInputListener(realInput);
    }

    applyCommittedBuybackNoteToRow(row, item.typeId);

    return { row, typeId: item.typeId, fuzzInput, realInput, isBpc, isManualFinancial };
}

function updateFinancialRow(row, item) {
    const rowKind = String(item.rowKind || 'material').toLowerCase() === 'bpc' ? 'bpc' : 'material';
    const rowKey = String(item.rowKey || `${rowKind}:${item.typeId}`);
    const isBpc = rowKind === 'bpc';
    const isManualFinancial = item.isManualFinancial === true;
    const imagePath = isBpc ? 'bp' : 'icon';
    const itemTypeName = String(item.typeName || item.name || item.type_id || item.typeId || '');
    const fixedUnitPrice = Number(item.unitPrice);
    const hasFixedUnitPrice = Number.isFinite(fixedUnitPrice) && fixedUnitPrice > 0;
    const requiredQty = Math.max(0, Math.ceil(Number(item.requiredQuantity ?? item.quantity) || 0));
    const ownedQty = Math.max(0, Math.ceil(Number(item.ownedQuantity) || 0));
    const payableQty = Math.max(0, Math.ceil(Number(item.quantity) || 0));

    row.setAttribute('data-type-id', String(item.typeId));
    row.setAttribute('data-row-kind', rowKind);
    row.setAttribute('data-row-key', rowKey);
    row.setAttribute('data-manual-financial', isManualFinancial ? 'true' : 'false');
    row.classList.toggle('table-warning', isBpc);

    const nameBadge = row.querySelector('.craft-planner-item-name');
    if (nameBadge) {
        nameBadge.textContent = itemTypeName;
    }

    let buybackSlot = row.querySelector('.craft-buyback-slot');
    if (!buybackSlot) {
        let buybackCell = row.querySelector('.craft-buyback-cell');
        if (!buybackCell) {
            buybackCell = document.createElement('td');
            buybackCell.className = 'text-center text-xs craft-buyback-cell';
            row.appendChild(buybackCell);
        }
        buybackSlot = document.createElement('span');
        buybackSlot.className = 'craft-buyback-slot d-inline-flex flex-wrap gap-1 justify-content-center';
        buybackSlot.setAttribute('data-export-ignore', '');
        buybackSlot.setAttribute('title', __('Not currently stocked in Material Exchange'));
        buybackSlot.textContent = '—';
        buybackCell.appendChild(buybackSlot);
    }

    const rowKindMarker = row.querySelector('.craft-row-kind-marker');
    if (rowKindMarker) {
        if (isBpc) {
            rowKindMarker.className = 'badge bg-warning-subtle text-warning-emphasis border border-warning-subtle ms-2 craft-row-kind-marker';
            rowKindMarker.textContent = __('BPC');
        } else {
            rowKindMarker.className = 'craft-row-kind-marker d-none';
            rowKindMarker.textContent = '';
        }
    }

    const img = row.querySelector('img');
    if (img) {
        img.alt = itemTypeName;
        img.src = `https://images.evetech.net/types/${item.typeId}/${imagePath}?size=32`;
    }

    const qtyCell = row.querySelector('.craft-financial-qty-cell') || row.querySelector('td[data-qty]');
    const qtyBadge = qtyCell ? qtyCell.querySelector('span.badge') : null;
    if (qtyCell) {
        qtyCell.dataset.qty = String(payableQty);
        qtyCell.dataset.qtyPay = String(payableQty);
        qtyCell.dataset.qtyRequired = String(requiredQty);
        qtyCell.dataset.qtyOwned = String(ownedQty);
    }
    if (qtyBadge) {
        qtyBadge.textContent = formatInteger(payableQty);
        qtyBadge.classList.remove('bg-primary', 'text-white', 'bg-warning', 'text-dark');
        if (isBpc) {
            qtyBadge.classList.add('bg-warning', 'text-dark');
        } else {
            qtyBadge.classList.add('bg-primary', 'text-white');
        }
    }

    let ownedNoteEl = row.querySelector('.financial-owned-note');
    if (!ownedNoteEl) {
        const qtyCell = qtyBadge ? qtyBadge.closest('td') : null;
        if (qtyCell) {
            ownedNoteEl = document.createElement('div');
            ownedNoteEl.className = 'text-muted text-xs mt-1 financial-owned-note d-none';
            qtyCell.appendChild(ownedNoteEl);
        }
    }
    if (ownedNoteEl) {
        const showOwnedNote = !isBpc && ownedQty > 0;
        ownedNoteEl.classList.toggle('d-none', !showOwnedNote);
        ownedNoteEl.textContent = `${__('Owned')}: ${formatInteger(ownedQty)} / ${__('Need')}: ${formatInteger(requiredQty)}`;
    }

    const realInput = row.querySelector('.real-price');
    const fuzzInput = row.querySelector('.fuzzwork-price');
    if (fuzzInput && isBpc) {
        setCraftPriceInputValue(fuzzInput, 0);
        fuzzInput.classList.remove('bg-warning', 'border-warning');
        fuzzInput.removeAttribute('title');
        if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function') {
            window.SimulationAPI.setPrice(item.typeId, 'fuzzwork', 0);
        }
    }

    if (realInput) {
        if (hasFixedUnitPrice) {
            setCraftPriceInputValue(realInput, fixedUnitPrice);
            realInput.readOnly = true;
            realInput.classList.add('readonly');
            realInput.dataset.fixedPrice = 'true';
            updatePriceInputManualState(realInput, true);
        } else if (realInput.dataset.fixedPrice === 'true') {
            realInput.readOnly = false;
            realInput.classList.remove('readonly');
            realInput.dataset.fixedPrice = 'false';
        }
    }

    applyCommittedBuybackNoteToRow(row, item.typeId);
}

// Cache the server-rendered dashboard ordering before any JS re-renders the Materials section.
let CRAFT_DASHBOARD_ORDERING_CACHE = null;

function getDashboardMaterialsOrdering() {
    if (CRAFT_DASHBOARD_ORDERING_CACHE) {
        return CRAFT_DASHBOARD_ORDERING_CACHE;
    }

    const container = document.getElementById('materialsGroupsContainer');
    const fallbackGroupName = __('Other');

    const groupOrder = new Map(); // groupName -> index
    const itemOrder = new Map(); // typeId -> { groupIdx, itemIdx }

    if (!container) {
        return { groupOrder, itemOrder, fallbackGroupName };
    }

    // Prefer the original server-rendered markup (.craft-group-card).
    const groupCards = Array.from(container.querySelectorAll('.craft-group-card'));
    if (groupCards.length > 0) {
        groupCards.forEach((card, groupIdx) => {
            const headerSpan = card.querySelector('.craft-group-header > span');
            let groupName = headerSpan && headerSpan.textContent ? headerSpan.textContent.trim() : '';
            if (!groupName) {
                groupName = fallbackGroupName;
            }
            if (!groupOrder.has(groupName)) {
                groupOrder.set(groupName, groupIdx);
            }

            const rows = Array.from(card.querySelectorAll('.craft-item-row[data-type-id]'));
            rows.forEach((row, itemIdx) => {
                const typeId = Number(row.getAttribute('data-type-id')) || 0;
                if (!typeId || itemOrder.has(typeId)) {
                    return;
                }
                itemOrder.set(typeId, { groupIdx, itemIdx });
            });
        });
    } else {
        // Fallback: JS-rendered markup from updateMaterialsTabFromState (bootstrap cards with a table).
        const cards = Array.from(container.querySelectorAll('.card'));
        cards.forEach((card, groupIdx) => {
            const headerLabel = card.querySelector('.card-header span.fw-semibold');
            let groupName = headerLabel && headerLabel.textContent ? headerLabel.textContent.trim() : '';
            if (!groupName) {
                groupName = fallbackGroupName;
            }
            if (!groupOrder.has(groupName)) {
                groupOrder.set(groupName, groupIdx);
            }

            const rows = Array.from(card.querySelectorAll('tbody tr[data-type-id]'));
            rows.forEach((row, itemIdx) => {
                const typeId = Number(row.getAttribute('data-type-id')) || 0;
                if (!typeId || itemOrder.has(typeId)) {
                    return;
                }
                itemOrder.set(typeId, { groupIdx, itemIdx });
            });
        });
    }

    const result = { groupOrder, itemOrder, fallbackGroupName };
    if (groupOrder.size > 0 || itemOrder.size > 0) {
        CRAFT_DASHBOARD_ORDERING_CACHE = result;
    }
    return result;
}

function getFinancialRowKey(item) {
    const explicitRowKey = String(item?.rowKey || '').trim();
    if (explicitRowKey) {
        return explicitRowKey;
    }
    const rowKind = String(item?.rowKind || 'material').toLowerCase() === 'bpc' ? 'bpc' : 'material';
    const typeId = Number(item?.typeId ?? item?.type_id) || 0;
    if (!typeId) {
        return null;
    }
    return `${rowKind}:${typeId}`;
}

function getBlueprintNameMapFromConfigPane() {
    const map = new Map();
    document.querySelectorAll('#configure-pane .craft-bp-card[data-blueprint-type-id]').forEach((card) => {
        const typeId = Number(card.getAttribute('data-blueprint-type-id')) || 0;
        if (!typeId || map.has(typeId)) {
            return;
        }
        const titleEl = card.querySelector('.card-title');
        const title = String(titleEl && titleEl.textContent ? titleEl.textContent : '').trim();
        if (title) {
            map.set(typeId, title);
        }
    });
    return map;
}

function getBlueprintUseSelectionFromDom() {
    const selections = new Map();
    document.querySelectorAll('#configure-pane input.bp-use-input[data-blueprint-type-id]').forEach((input) => {
        const blueprintTypeId = Number(input.getAttribute('data-blueprint-type-id')) || 0;
        if (!blueprintTypeId) {
            return;
        }
        const selected = !input.disabled && Boolean(input.checked);
        selections.set(blueprintTypeId, selected);
    });
    return selections;
}

function buildBlueprintUsageContextByProductType() {
    const payload = window.BLUEPRINT_DATA || {};
    const blueprintConfigs = getBlueprintConfigsForFinancialPlanner();
    const blueprintNames = getBlueprintNameMapFromConfigPane();
    const selectedByBlueprintType = getBlueprintUseSelectionFromDom();
    const coverageByBlueprintType = getCanonicalBpcCoverageByBlueprintType();
    const byProductType = new Map();

    blueprintConfigs.forEach((bp) => {
        const blueprintTypeId = Number(bp?.type_id || bp?.typeId) || 0;
        const productTypeId = Number(bp?.product_type_id || bp?.productTypeId || 0) || 0;
        if (!blueprintTypeId || !productTypeId) {
            return;
        }

        const userOwns = Boolean(
            bp?.user_owns
            ?? bp?.userOwns
            ?? bp?.is_owned
            ?? bp?.isOwned
        );
        const hasShared = Boolean(bp?.shared_copies_available ?? bp?.sharedCopiesAvailable);
        const available = userOwns || hasShared;
        const coverageEntry = coverageByBlueprintType.get(blueprintTypeId) || null;
        const boughtContractCount = Array.isArray(coverageEntry?.selected_contract_ids)
            ? coverageEntry.selected_contract_ids.length
            : 0;
        const boughtRuns = Number(coverageEntry?.contract_runs_selected) || 0;
        const ownedRunsSelected = Number(coverageEntry?.owned_runs_selected) || 0;
        const requiredRuns = Number(coverageEntry?.required_runs) || 0;
        const remainingRuns = Number(coverageEntry?.remaining_runs) || 0;
        const availableForPlanning = available || boughtContractCount > 0;
        const defaultSelected = false;
        const selected = selectedByBlueprintType.has(blueprintTypeId)
            ? selectedByBlueprintType.get(blueprintTypeId)
            : defaultSelected;

        const meInput = document.querySelector(`#configure-pane input[name="me_${blueprintTypeId}"]`);
        const teInput = document.querySelector(`#configure-pane input[name="te_${blueprintTypeId}"]`);
        const meValue = meInput ? (Number(meInput.value) || 0) : (Number(bp?.material_efficiency || 0) || 0);
        const teValue = teInput ? (Number(teInput.value) || 0) : (Number(bp?.time_efficiency || 0) || 0);
        const blueprintName = String(
            blueprintNames.get(blueprintTypeId)
            || bp?.type_name
            || bp?.typeName
            || `Blueprint ${blueprintTypeId}`
        ).trim();

        const entry = {
            blueprintTypeId,
            productTypeId,
            blueprintName,
            active: availableForPlanning && selected,
            selected: Boolean(selected),
            available: Boolean(availableForPlanning),
            owned: Boolean(userOwns),
            isCopy: Boolean(bp?.is_copy ?? bp?.isCopy) || (!userOwns && hasShared) || boughtContractCount > 0,
            me: meValue,
            te: teValue,
            defaultMe: 0,
            defaultTe: 0,
            boughtContractCount,
            boughtRuns,
            ownedRunsSelected,
            requiredRuns,
            remainingRuns,
        };

        const existing = byProductType.get(productTypeId);
        if (!existing || (!existing.active && entry.active)) {
            byProductType.set(productTypeId, entry);
        }
    });

    // Ensure all basket products are recognized
    const basketProducts = typeof getBasketProducts === 'function' ? getBasketProducts() : [];
    basketProducts.forEach(prod => {
        const prodTypeId = Number(prod.product_type_id || prod.type_id || 0);
        const bpId = Number(prod.blueprint_type_id || prod.type_id || 0);
        if (prodTypeId > 0 && bpId > 0 && (!byProductType.has(prodTypeId) || !byProductType.get(prodTypeId).active)) {
            const bpName = blueprintNames.get(bpId) || prod.blueprint_name || `Blueprint ${bpId}`;
            byProductType.set(prodTypeId, {
                blueprintTypeId: bpId,
                productTypeId: prodTypeId,
                blueprintName: String(bpName).trim(),
                active: true,
                selected: true,
                available: true,
                owned: true,
                isCopy: true,
                me: 0,
                te: 0,
                defaultMe: 0,
                defaultTe: 0,
                boughtContractCount: 0,
                boughtRuns: 0,
                ownedRunsSelected: 0,
                requiredRuns: Math.max(1, Number(prod.runs) || 1),
                remainingRuns: 0,
            });
        }
    });

    // Fallback: include main blueprint if not present in configs
    const mainProductTypeId = Number(payload.product_type_id || payload.productTypeId || 0) || 0;
    const mainBlueprintTypeId = Number(payload.bp_type_id || payload.type_id || 0) || 0;
    if (mainProductTypeId && mainBlueprintTypeId && !byProductType.has(mainProductTypeId)) {
        const fallbackName = blueprintNames.get(mainBlueprintTypeId) || payload.name || `Blueprint ${mainBlueprintTypeId}`;
        byProductType.set(mainProductTypeId, {
            blueprintTypeId: mainBlueprintTypeId,
            productTypeId: mainProductTypeId,
            blueprintName: String(fallbackName).trim(),
            active: true,
            selected: true,
            available: true,
            owned: true,
            isCopy: Boolean(payload?.main_bp_info?.is_copy),
            me: Number(payload.me || 0) || 0,
            te: Number(payload.te || 0) || 0,
            defaultMe: 0,
            defaultTe: 0,
            boughtContractCount: 0,
            boughtRuns: 0,
            ownedRunsSelected: 0,
            requiredRuns: 0,
            remainingRuns: 0,
        });
    }

    return byProductType;
}

function clampInt(value, minValue, maxValue) {
    const numeric = Number(value);
    if (!Number.isFinite(numeric)) {
        return minValue;
    }
    return Math.max(minValue, Math.min(Math.floor(numeric), maxValue));
}

function getLiveCraftPayloadRequestRootMeTe() {
    let rootMe = Number(window.BLUEPRINT_DATA?.me) || 0;
    let rootTe = Number(window.BLUEPRINT_DATA?.te) || 0;

    const formMeInput = document.querySelector('#blueprint-control-form input[name="me"]');
    const formTeInput = document.querySelector('#blueprint-control-form input[name="te"]');
    if (formMeInput) {
        rootMe = clampInt(formMeInput.value, 0, 10);
    }
    if (formTeInput) {
        rootTe = clampInt(formTeInput.value, 0, 20);
    }

    const mainBlueprintTypeId = Number(getCurrentBlueprintTypeId()) || 0;
    if (mainBlueprintTypeId > 0) {
        const mainMeInput = document.querySelector(`#configure-pane input[name="me_${mainBlueprintTypeId}"]`);
        const mainTeInput = document.querySelector(`#configure-pane input[name="te_${mainBlueprintTypeId}"]`);
        if (mainMeInput) {
            rootMe = clampInt(mainMeInput.value, 0, 10);
        }
        if (mainTeInput) {
            rootTe = clampInt(mainTeInput.value, 0, 20);
        }
    }

    return { me: rootMe, te: rootTe };
}

function collectLiveCraftPayloadMeTeOverrides() {
    const overrides = [];
    const mainBlueprintTypeId = Number(getCurrentBlueprintTypeId()) || 0;

    document.querySelectorAll('#configure-pane .craft-bp-card[data-blueprint-type-id]').forEach((card) => {
        const blueprintTypeId = Number(card.getAttribute('data-blueprint-type-id')) || 0;
        if (!blueprintTypeId) {
            return;
        }

        const meInput = card.querySelector(`input[name="me_${blueprintTypeId}"]`);
        const teInput = card.querySelector(`input[name="te_${blueprintTypeId}"]`);
        if (!meInput && !teInput) {
            return;
        }

        const useInput = card.querySelector(`input.bp-use-input[data-blueprint-type-id="${blueprintTypeId}"]`);
        const isMainBlueprint = blueprintTypeId === mainBlueprintTypeId;
        const isActiveInConfigure = isMainBlueprint || Boolean(useInput && !useInput.disabled && useInput.checked);
        if (!isActiveInConfigure) {
            return;
        }

        if (meInput) {
            overrides.push([`me_${blueprintTypeId}`, String(clampInt(meInput.value, 0, 10))]);
        }
        if (teInput) {
            overrides.push([`te_${blueprintTypeId}`, String(clampInt(teInput.value, 0, 20))]);
        }
    });

    overrides.sort((left, right) => String(left[0]).localeCompare(String(right[0])));
    return overrides;
}

function buildLiveCraftPayloadRequest() {
    const isMultiProduct = Array.isArray(CRAFT_BASKET_STATE.products) && CRAFT_BASKET_STATE.products.length > 0;
    const endpoint = String(
        (isMultiProduct && window.BLUEPRINT_DATA?.urls?.craft_bp_payload_multi)
        || window.BLUEPRINT_DATA?.urls?.craft_bp_payload
        || '/indy_hub/api/craft-bp-payload/'
    ).trim();
    if (!endpoint) {
        return null;
    }

    const runsValue = Math.max(1, Number(document.getElementById('runsInput')?.value || window.BLUEPRINT_DATA?.num_runs || 1) || 1);
    const root = getLiveCraftPayloadRequestRootMeTe();
    const overrides = collectLiveCraftPayloadMeTeOverrides();
    const buildEnvironment = getBuildEnvironmentFromDom();
    const basketProducts = isMultiProduct ? CRAFT_BASKET_STATE.products.map((p) => ({
        blueprint_type_id: Number(p.blueprint_type_id || p.type_id),
        blueprint_name: String(p.blueprint_name || p.name || ''),
        runs: Math.max(1, Number(p.runs) || 1),
        product_type_id: p.product_type_id ? Number(p.product_type_id) : undefined,
    })) : [];

    const signature = JSON.stringify({
        runs: runsValue,
        me: root.me,
        te: root.te,
        products: basketProducts,
        overrides,
        buildEnvironment: {
            structureType: String(buildEnvironment?.structureType || 'none').trim().toLowerCase(),
            rigKeys: Array.isArray(buildEnvironment?.rigKeys) ? buildEnvironment.rigKeys : [],
            structureMaterialBonus: Number(buildEnvironment?.structureMaterialBonus) || 0,
            rigMaterialBonus: Number(buildEnvironment?.rigMaterialBonus) || 0,
            effectiveMaterialBonus: Number(buildEnvironment?.effectiveMaterialBonus) || 0,
        },
    });

    const requestUrl = new URL(endpoint, window.location.origin);
    requestUrl.searchParams.set('runs', String(runsValue));
    requestUrl.searchParams.set('me', String(root.me));
    requestUrl.searchParams.set('te', String(root.te));
    if (basketProducts.length > 0) {
        requestUrl.searchParams.set('products', JSON.stringify(basketProducts));
    }
    if (buildEnvironment && typeof buildEnvironment === 'object') {
        const structureType = String(buildEnvironment.structureType || 'none').trim().toLowerCase();
        if (structureType && structureType !== 'none') {
            requestUrl.searchParams.set('build_structure', structureType);
        }
        const rigKeys = Array.isArray(buildEnvironment.rigKeys)
            ? buildEnvironment.rigKeys.map((key) => String(key || '').trim().toLowerCase()).filter(Boolean)
            : [];
        if (rigKeys.length > 0) {
            requestUrl.searchParams.set('build_rigs', rigKeys.join(','));
        }
        const structureBonus = Number(buildEnvironment.structureMaterialBonus) || 0;
        const rigBonus = Number(buildEnvironment.rigMaterialBonus) || 0;
        const effectiveBonus = Number(buildEnvironment.effectiveMaterialBonus) || 0;
        if (structureBonus > 0) {
            requestUrl.searchParams.set('build_structure_material_bonus', String(structureBonus));
        }
        if (rigBonus > 0) {
            requestUrl.searchParams.set('build_rig_material_bonus', String(rigBonus));
        }
        if (effectiveBonus > 0) {
            requestUrl.searchParams.set('build_effective_material_bonus', String(effectiveBonus));
        }
    }
    overrides.forEach(([key, value]) => {
        requestUrl.searchParams.set(key, value);
    });
    if (window.INDY_HUB_DEBUG) {
        requestUrl.searchParams.set('indy_debug', '1');
    }

    return {
        signature,
        url: requestUrl.toString(),
    };
}

function renderMaterialsTreeFromPayload(materialsTree) {
    const treeContainer = document.getElementById('tab-tree');
    if (!treeContainer || !Array.isArray(materialsTree)) {
        return;
    }

    const priorSwitchStates = new Map();
    treeContainer.querySelectorAll('input.mat-switch[data-type-id]').forEach((sw) => {
        const typeId = Number(sw.getAttribute('data-type-id'));
        if (typeId) {
            priorSwitchStates.set(typeId, sw.checked);
        }
    });

    const priorOpenTypeIds = new Set();
    const priorOpenPaths = new Set();
    treeContainer.querySelectorAll('details').forEach((det) => {
        if (det.open) {
            const summary = det.querySelector(':scope > summary[data-type-id]');
            const typeId = Number(summary?.getAttribute('data-type-id') || 0);
            if (typeId > 0) {
                priorOpenTypeIds.add(typeId);
            }
            const pathKey = det.getAttribute('data-tree-path');
            if (pathKey) {
                priorOpenPaths.add(pathKey);
            }
        }
    });

    function buildNodeHtml(mat, level, pathPrefix = '') {
        const typeId = Number(mat.type_id || mat.typeId || 0);
        const typeName = String(mat.type_name || mat.typeName || '');
        const qty = Number(mat.quantity || mat.qty || 0);
        const qtyDefault = Number(mat.quantity_default || mat.quantityDefault || qty);
        const subMaterials = Array.isArray(mat.sub_materials) ? mat.sub_materials : [];
        const hasSub = subMaterials.length > 0;
        const currentPath = pathPrefix ? `${pathPrefix}-${typeId}` : String(typeId);

        const isChecked = priorSwitchStates.has(typeId) ? priorSwitchStates.get(typeId) : true;
        const isOpen = priorOpenTypeIds.has(typeId) || priorOpenPaths.has(currentPath);
        const modeLabel = isChecked ? __('Prod') : __('Buy');
        const modeBadgeClass = isChecked ? 'bg-success text-white' : 'bg-primary text-white';

        let subHtml = '';
        if (hasSub) {
            subHtml = `<ul class="list-unstyled ms-3">
                ${subMaterials.map((sub, idx) => `<li>${buildNodeHtml(sub, level + 1, `${currentPath}_${idx}`)}</li>`).join('')}
            </ul>`;
        }

        const defaultQtySpan = (qtyDefault && qtyDefault !== qty)
            ? `<span class="ms-1 tree-qty-default-wrap">(<span class="text-decoration-line-through tree-qty-default">x${formatInteger(qtyDefault)}</span>)</span>`
            : '';

        const switchHtml = hasSub ? `
            <span class="ms-auto"></span>
            <div class="mat-switch-group d-flex align-items-center gap-2">
                <div class="form-switch">
                    <input class="form-check-input mat-switch"
                            type="checkbox"
                            id="mat-switch-${typeId}"
                            data-type-id="${typeId}"
                            ${isChecked ? 'checked' : ''}
                            style="cursor:pointer; accent-color: #0d6efd">
                    <label class="form-check-label visually-hidden" for="mat-switch-${typeId}">${__('Mode prod/buy')}</label>
                </div>
                <span class="mode-label badge px-2 py-1 fw-bold ${modeBadgeClass}" style="font-size:0.85em;">${modeLabel}</span>
            </div>
        ` : '';

        const iconHtml = hasSub
            ? `<span class="summary-icon"><i class="fas fa-caret-${isOpen ? 'down' : 'right'}"></i></span>`
            : `<span class="me-2" style="width:2.5rem;display:inline-block;"></span>`;

        return `
            <details class="mb-2" data-tree-path="${currentPath}" ${isOpen ? 'open' : ''}>
                <summary class="d-flex align-items-center gap-2 py-1"
                        data-type-id="${typeId}"
                        data-type-name="${escapeHtml(typeName)}"
                        data-qty="${qty}"
                        data-qty-default="${qtyDefault}"
                        data-tree-id="${typeId}">
                    ${iconHtml}
                    <span class="blueprint-icon" style="width:28px;height:28px;">
                        <img src="https://images.evetech.net/types/${typeId}/icon?size=32"
                            alt="${escapeHtml(typeName)}"
                            style="width:28px;height:28px;object-fit:cover;border-radius:6px;background:#f3f4f6"
                            onerror="this.style.display='none';if(this.nextElementSibling)this.nextElementSibling.style.display='flex';">
                        <span class="fallback" style="display:none;"><i class="fas fa-cube"></i></span>
                    </span>
                    <span class="fw-bold">${escapeHtml(typeName)}</span>
                    <span class="text-muted tree-qty-wrap">
                        <span class="tree-qty-current">x${formatInteger(qty)}</span>
                        ${defaultQtySpan}
                    </span>
                    ${hasSub ? '<span class="small text-body-secondary opacity-75 tree-bp-context d-none"></span>' : ''}
                    ${switchHtml}
                </summary>
                ${subHtml}
            </details>
        `;
    }

    if (materialsTree.length === 0) {
        treeContainer.innerHTML = `<div class="alert alert-info mb-0">${__('No sub-productions detected for this blueprint.')}</div>`;
        return;
    }

    treeContainer.innerHTML = `<ul class="list-unstyled ms-1">
        ${materialsTree.map((mat, idx) => `<li>${buildNodeHtml(mat, 0, `root_${idx}`)}</li>`).join('')}
    </ul>`;

    if (typeof refreshTreeQuantityLabels === 'function') {
        refreshTreeQuantityLabels();
    }
    if (typeof refreshTreeOwnedBadges === 'function') {
        refreshTreeOwnedBadges();
    }
    if (typeof refreshTreeSwitchHierarchy === 'function') {
        refreshTreeSwitchHierarchy();
    }
    if (typeof refreshTreeSummaryIcons === 'function') {
        refreshTreeSummaryIcons();
    }
}

function setSimulationLoadingState(isLoading, message = '') {
    const statusBadge = document.getElementById('simulationStatus');
    const basketSpinner = document.getElementById('basketLoadingSpinner');
    const treeTab = document.getElementById('tab-tree');
    const materialsContainer = document.getElementById('materialsGroupsContainer');

    if (isLoading) {
        if (statusBadge) {
            statusBadge.className = 'badge bg-primary text-white d-inline-flex align-items-center gap-1';
            statusBadge.innerHTML = `<i class="fas fa-spinner fa-spin"></i> <span>${message || __('Updating simulation...')}</span>`;
            statusBadge.classList.remove('d-none');
        }
        if (basketSpinner) {
            basketSpinner.classList.remove('d-none');
        }
        if (treeTab) {
            treeTab.style.transition = 'opacity 0.2s';
            treeTab.style.opacity = '0.6';
        }
        if (materialsContainer) {
            materialsContainer.style.transition = 'opacity 0.2s';
            materialsContainer.style.opacity = '0.6';
        }
    } else {
        if (statusBadge) {
            statusBadge.className = 'badge bg-success text-white d-inline-flex align-items-center gap-1';
            statusBadge.innerHTML = `<i class="fas fa-check"></i> <span>${__('Simulation updated')}</span>`;
            setTimeout(() => {
                if (!CRAFT_LIVE_PAYLOAD_STATE.loading && statusBadge) {
                    statusBadge.classList.add('d-none');
                }
            }, 1200);
        }
        if (basketSpinner) {
            basketSpinner.classList.add('d-none');
        }
        if (treeTab) {
            treeTab.style.opacity = '1';
        }
        if (materialsContainer) {
            materialsContainer.style.opacity = '1';
        }
    }
}

function applyLiveCraftPayload(payload) {
    if (!payload || typeof payload !== 'object') {
        return;
    }

    if (!window.BLUEPRINT_DATA || typeof window.BLUEPRINT_DATA !== 'object') {
        window.BLUEPRINT_DATA = {};
    }

    const target = window.BLUEPRINT_DATA;
    [
        'type_id',
        'bp_type_id',
        'num_runs',
        'me',
        'te',
        'product_type_id',
        'output_qty_per_run',
        'final_product_qty',
        'materials_tree',
        'consolidated_materials',
        'summary',
        'recipe_map',
        'products',
        'price_estimates',
    ].forEach((key) => {
        if (Object.prototype.hasOwnProperty.call(payload, key)) {
            target[key] = payload[key];
        }
    });

    if (Array.isArray(payload.products) && payload.products.length > 0) {
        syncBasketFromPayloadProducts(payload.products);
    }
    renderPerProductBreakdown();

    if (Array.isArray(payload.materials_tree)) {
        renderMaterialsTreeFromPayload(payload.materials_tree);
    }

    const kpiRuns = document.getElementById('kpiRunsDisplay');
    const kpiOutput = document.getElementById('kpiOutputDisplay');
    const kpiMe = document.getElementById('kpiMeDisplay');
    const kpiTe = document.getElementById('kpiTeDisplay');

    const totalRuns = Array.isArray(payload.products) && payload.products.length > 0
        ? payload.products.reduce((acc, p) => acc + (Number(p.runs) || 1), 0)
        : (Number(payload.num_runs) || 1);
    const totalOutput = Array.isArray(payload.products) && payload.products.length > 0
        ? payload.products.reduce((acc, p) => acc + (Number(p.final_product_qty || p.output_qty || (p.runs * (p.output_qty_per_run || 1))) || 0), 0)
        : (Number(payload.final_product_qty || payload.num_runs) || 1);

    if (kpiRuns) kpiRuns.textContent = formatInteger(totalRuns);
    if (kpiOutput) kpiOutput.textContent = formatInteger(totalOutput);
    if (kpiMe && payload.me !== undefined) kpiMe.textContent = String(payload.me);
    if (kpiTe && payload.te !== undefined) kpiTe.textContent = String(payload.te);

    const bpCountEl = document.getElementById('totalBlueprintsCount');
    const matCountEl = document.getElementById('totalMaterialsCount');
    const profitEl = document.getElementById('quickProfit');
    const marginEl = document.getElementById('quickMargin');

    if (bpCountEl && payload.summary?.total_products !== undefined) {
        bpCountEl.textContent = formatInteger(payload.summary.total_products);
    }
    if (matCountEl && payload.summary?.total_items !== undefined) {
        matCountEl.textContent = formatInteger(payload.summary.total_items);
    }
    if (profitEl && payload.summary?.total_profit !== undefined) {
        const profit = Number(payload.summary.total_profit) || 0;
        profitEl.textContent = (profit >= 0 ? '+' : '') + formatCraftPriceInputValue(profit) + ' ISK';
        profitEl.className = `craft-stat-value ${profit >= 0 ? 'text-success' : 'text-danger'}`;
    }
    if (marginEl && payload.summary?.margin !== undefined) {
        const margin = Number(payload.summary.margin) || 0;
        marginEl.textContent = `${margin.toFixed(1)}%`;
    }

    const hiddenRuns = document.getElementById('runsInput');
    if (hiddenRuns) {
        hiddenRuns.value = String(totalRuns);
    }

    if (typeof syncCraftFinalProductLabel === 'function') {
        syncCraftFinalProductLabel();
    }
}

async function refreshLiveCraftPayloadFromConfigure({ force = false } = {}) {
    const request = buildLiveCraftPayloadRequest();
    if (!request) {
        return false;
    }
    if (!force && request.signature === CRAFT_LIVE_PAYLOAD_STATE.lastSignature) {
        return false;
    }

    CRAFT_LIVE_PAYLOAD_STATE.lastSignature = request.signature;
    const requestSeq = ++CRAFT_LIVE_PAYLOAD_STATE.requestSeq;
    CRAFT_LIVE_PAYLOAD_STATE.loading = true;
    setSimulationLoadingState(true, __('Updating simulation...'));

    try {
        const response = await fetch(request.url, {
            headers: { 'Accept': 'application/json' },
            credentials: 'same-origin',
        });
        if (!response.ok) {
            throw new Error(`craft_bp_payload failed: ${response.status}`);
        }
        const payload = await response.json();
        if (requestSeq !== CRAFT_LIVE_PAYLOAD_STATE.requestSeq) {
            return false;
        }

        applyLiveCraftPayload(payload);
        CRAFT_COMPUTED_NEEDED_ROWS = null;
        if (window.SimulationAPI && typeof window.SimulationAPI.refreshFromDom === 'function') {
            window.SimulationAPI.refreshFromDom();
        }
        refreshTabsAfterStateChange({ forceNeeded: true });
        return true;
    } catch (error) {
        if (requestSeq === CRAFT_LIVE_PAYLOAD_STATE.requestSeq) {
            console.error('[CraftBP] Live payload refresh failed', error);
        }
        return false;
    } finally {
        if (requestSeq === CRAFT_LIVE_PAYLOAD_STATE.requestSeq) {
            CRAFT_LIVE_PAYLOAD_STATE.loading = false;
            setSimulationLoadingState(false);
            if (CRAFT_LIVE_PAYLOAD_STATE.queued) {
                CRAFT_LIVE_PAYLOAD_STATE.queued = false;
                refreshLiveCraftPayloadFromConfigure({ force: true });
            }
        }
    }
}

function scheduleLiveCraftPayloadRefresh(eventType = 'input') {
    const delayMs = eventType === 'change' ? 120 : 320;
    if (CRAFT_LIVE_PAYLOAD_STATE.debounceTimer) {
        window.clearTimeout(CRAFT_LIVE_PAYLOAD_STATE.debounceTimer);
    }
    CRAFT_LIVE_PAYLOAD_STATE.debounceTimer = window.setTimeout(() => {
        CRAFT_LIVE_PAYLOAD_STATE.debounceTimer = null;
        if (CRAFT_LIVE_PAYLOAD_STATE.loading) {
            CRAFT_LIVE_PAYLOAD_STATE.queued = true;
            return;
        }
        refreshLiveCraftPayloadFromConfigure();
    }, delayMs);
}

function getBlueprintUsageContextForProductType(typeId, contextsByProductType = null) {
    const productTypeId = Number(typeId) || 0;
    if (!productTypeId) {
        return null;
    }
    const contexts = contextsByProductType instanceof Map
        ? contextsByProductType
        : buildBlueprintUsageContextByProductType();
    return contexts.get(productTypeId) || null;
}

function isBlueprintActiveForProductType(typeId, contextsByProductType = null) {
    const context = getBlueprintUsageContextForProductType(typeId, contextsByProductType);
    if (!context) {
        return true;
    }
    return Boolean(context.active);
}

function formatBlueprintContextForPlanItem(typeId, contextsByProductType = null) {
    const context = getBlueprintUsageContextForProductType(typeId, contextsByProductType);
    if (!context) {
        return __('BPC: none');
    }
    if (!context.available) {
        return __('BPC: unavailable (BP ME 0 / Default ME 0)');
    }
    if (!context.active) {
        return __('BPC: not selected (BP ME 0 / Default ME 0)');
    }

    const sourceInfo = getBlueprintSourceInfo(context);
    const sourceLabel = sourceInfo.label;
    const bpMe = Number(context.me) || 0;
    const defaultMe = Number(context.defaultMe) || 0;
    const meDelta = bpMe - defaultMe;
    const deltaPrefix = meDelta >= 0 ? '+' : '';
    return `${__('BPC')}: ${context.blueprintName} (${sourceLabel}) | ${__('BP ME')}: ${bpMe} | ${__('Default ME')}: ${defaultMe} | ${__('Delta')}: ${deltaPrefix}${meDelta}`;
}

function getBlueprintSourceInfo(context) {
    const boughtContractCount = Number(context?.boughtContractCount) || 0;
    const boughtRuns = Number(context?.boughtRuns) || 0;
    const ownedRunsSelected = Number(context?.ownedRunsSelected) || 0;
    if (boughtContractCount > 0 && ownedRunsSelected > 0) {
        return {
            sourceKey: 'mixed',
            label: `${__('Mixed')} (${formatInteger(boughtContractCount)} ${__('contracts')} / ${formatInteger(boughtRuns)} ${__('runs')})`,
            badgeClass: 'text-bg-warning',
        };
    }
    if (boughtContractCount > 0) {
        return {
            sourceKey: 'bought_bpc',
            label: `${__('Bought BPC')} (${formatInteger(boughtContractCount)} ${__('contracts')} / ${formatInteger(boughtRuns)} ${__('runs')})`,
            badgeClass: 'text-bg-warning',
        };
    }
    if (context?.owned) {
        if (context?.isCopy) {
            return {
                sourceKey: 'owned_bpc',
                label: __('Owned BPC'),
                badgeClass: 'text-bg-primary',
            };
        }
        return {
            sourceKey: 'owned_bpo',
            label: __('Owned BPO'),
            badgeClass: 'text-bg-info',
        };
    }
    return {
        sourceKey: 'shared_bpc',
        label: __('Shared BPC'),
        badgeClass: 'text-bg-secondary',
    };
}

function formatBlueprintCoverageTooltip(context) {
    if (!context) {
        return '';
    }
    const requiredRuns = Math.max(0, Number(context.requiredRuns) || 0);
    const ownedRuns = Math.max(0, Number(context.ownedRunsSelected) || 0);
    const contractRuns = Math.max(0, Number(context.boughtRuns) || 0);
    const remainingRuns = Math.max(0, Number(context.remainingRuns) || 0);
    return [
        `${__('Required runs')}: ${formatInteger(requiredRuns)}`,
        `${__('Owned selected runs')}: ${formatInteger(ownedRuns)}`,
        `${__('Bought selected runs')}: ${formatInteger(contractRuns)}`,
        `${__('Remaining runs')}: ${formatInteger(remainingRuns)}`,
    ].join(' | ');
}

function formatBlueprintContextForTreeItem(typeId, contextsByProductType = null) {
    const numericTypeId = Number(typeId) || 0;
    if (!numericTypeId) {
        return null;
    }
    const context = getBlueprintUsageContextForProductType(numericTypeId, contextsByProductType);
    if (!context || !context.active) {
        return null;
    }
    const mode = getTreeSwitchModeForType(numericTypeId);
    if (mode !== 'prod') {
        return null;
    }
    const sourceInfo = getBlueprintSourceInfo(context);
    return {
        text: `${sourceInfo.label} | ${__('ME')} ${Number(context.me) || 0} / ${__('TE')} ${Number(context.te) || 0}`,
        badgeClass: sourceInfo.badgeClass,
        tooltip: formatBlueprintCoverageTooltip(context),
    };
}

function refreshTreeBlueprintContextLabels() {
    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        return;
    }
    const contextsByProductType = buildBlueprintUsageContextByProductType();
    treeTab.querySelectorAll('summary[data-type-id]').forEach((summaryEl) => {
        const typeId = Number(summaryEl.getAttribute('data-type-id') || 0) || 0;
        const contextEl = summaryEl.querySelector('.tree-bp-context');
        if (!contextEl || !typeId) {
            return;
        }
        const contextPayload = formatBlueprintContextForTreeItem(typeId, contextsByProductType);
        if (!contextPayload) {
            contextEl.textContent = '';
            contextEl.removeAttribute('title');
            contextEl.className = 'small text-body-secondary opacity-75 tree-bp-context d-none';
            return;
        }
        contextEl.textContent = contextPayload.text;
        contextEl.setAttribute('title', contextPayload.tooltip || '');
        contextEl.className = `small badge ${contextPayload.badgeClass || 'text-bg-secondary'} tree-bp-context`;
    });
}

function getAppliedMeForTreeSummary(summaryEl, contextsByProductType = null) {
    if (!summaryEl) {
        return 0;
    }

    const currentDetails = summaryEl.closest('details');
    const parentDetails = currentDetails && currentDetails.parentElement
        ? currentDetails.parentElement.closest('details')
        : null;

    // Top-level tree rows are governed by the main blueprint ME.
    if (!parentDetails) {
        return Math.max(0, Number(window.BLUEPRINT_DATA?.me || 0) || 0);
    }

    const parentSummary = parentDetails.querySelector('summary[data-type-id]');
    if (!parentSummary) {
        return 0;
    }
    const parentTypeId = Number(parentSummary.getAttribute('data-type-id') || 0) || 0;
    if (!parentTypeId) {
        return 0;
    }
    const parentMode = getTreeSwitchModeForType(parentTypeId);
    if (parentMode !== 'prod') {
        return 0;
    }
    const parentContext = getBlueprintUsageContextForProductType(parentTypeId, contextsByProductType);
    if (!parentContext || !parentContext.active) {
        return 0;
    }
    return Math.max(0, Number(parentContext.me) || 0);
}

function refreshTreeQuantityLabels() {
    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        return;
    }

    treeTab.querySelectorAll('summary[data-type-id]').forEach((summaryEl) => {
        const qtyWrap = summaryEl.querySelector('.tree-qty-wrap');
        const currentQtyEl = qtyWrap ? qtyWrap.querySelector('.tree-qty-current') : null;
        if (!qtyWrap || !currentQtyEl) {
            return;
        }

        const currentQtyRaw = Number(summaryEl.getAttribute('data-qty') || 0);
        const defaultQtyRaw = Number(summaryEl.getAttribute('data-qty-default') || currentQtyRaw || 0);
        const currentQty = Number.isFinite(currentQtyRaw) ? Math.max(0, Math.ceil(currentQtyRaw)) : 0;
        const defaultQty = Number.isFinite(defaultQtyRaw) ? Math.max(0, Math.ceil(defaultQtyRaw)) : 0;

        currentQtyEl.textContent = `x${formatInteger(currentQty)}`;

        let defaultWrap = qtyWrap.querySelector('.tree-qty-default-wrap');
        let defaultQtyEl = qtyWrap.querySelector('.tree-qty-default');

        if (currentQty !== defaultQty) {
            if (!defaultWrap) {
                defaultWrap = document.createElement('span');
                defaultWrap.className = 'ms-1 tree-qty-default-wrap';
                defaultWrap.innerHTML = `(<span class="text-decoration-line-through tree-qty-default"></span>)`;
                qtyWrap.appendChild(defaultWrap);
                defaultQtyEl = defaultWrap.querySelector('.tree-qty-default');
            }
            if (defaultQtyEl) {
                defaultQtyEl.textContent = `x${formatInteger(defaultQty)}`;
            }
            defaultWrap.classList.remove('d-none');
        } else if (defaultWrap) {
            defaultWrap.classList.add('d-none');
        }
    });
}

/**
 * Annotate production tree nodes that the owned-materials list covers.
 * Pass 1 of the allocation spends stock on components, so a node marked here is
 * one whose sub-tree of raw material demand has been removed downstream.
 */
function refreshTreeOwnedBadges() {
    const treeTab = document.getElementById('tab-tree');
    if (!treeTab) {
        return;
    }

    const allocation = getOwnedAllocation();
    // Only pass 1 (components) is shown here. appliedByType would also include
    // raw materials, and every occurrence of a shared mineral carries the same
    // data-type-id, so raw badges would repeat the same global total on dozens
    // of nodes.
    const appliedByType = allocation && allocation.componentAppliedByType instanceof Map
        ? allocation.componentAppliedByType
        : new Map();
    const requiredByType = allocation && allocation.requiredByType instanceof Map
        ? allocation.requiredByType
        : new Map();

    treeTab.querySelectorAll('summary[data-type-id]').forEach((summaryEl) => {
        const typeId = Number(summaryEl.getAttribute('data-type-id') || 0) || 0;
        // A node without a prod/buy switch is a leaf, i.e. a pass 2 material.
        const isCraftable = !!summaryEl.querySelector('input.mat-switch');
        const ownedQty = (typeId && isCraftable)
            ? Math.max(0, Number(appliedByType.get(typeId) || 0))
            : 0;
        const requiredQty = typeId ? Math.max(0, Number(requiredByType.get(typeId) || 0)) : 0;
        const qtyWrap = summaryEl.querySelector('.tree-qty-wrap');
        let badgeEl = summaryEl.querySelector('.tree-owned-badge');

        if (ownedQty <= 0) {
            if (badgeEl) {
                badgeEl.remove();
            }
            summaryEl.classList.remove('craft-tree-node-owned');
            return;
        }

        if (!badgeEl && qtyWrap && qtyWrap.parentElement) {
            badgeEl = document.createElement('span');
            badgeEl.className = 'badge bg-secondary-subtle text-secondary-emphasis ms-2 text-xs tree-owned-badge';
            qtyWrap.parentElement.insertBefore(badgeEl, qtyWrap.nextSibling);
        }
        if (badgeEl) {
            badgeEl.textContent = `${__('Owned')} x${formatInteger(ownedQty)}`;
            badgeEl.setAttribute(
                'title',
                `${__('Owned')}: ${formatInteger(ownedQty)} / ${__('Need')}: ${formatInteger(requiredQty)}`
            );
        }
        summaryEl.classList.toggle('craft-tree-node-owned', requiredQty > 0 && ownedQty >= requiredQty);
    });
}

function getBlueprintConfigsForFinancialPlanner() {
    const payload = window.BLUEPRINT_DATA || {};
    let configs = [];
    if (Array.isArray(payload.blueprint_configs)) {
        configs = [...payload.blueprint_configs];
    } else if (Array.isArray(payload.blueprintConfigs)) {
        configs = [...payload.blueprintConfigs];
    }

    const existingTypeIds = new Set(configs.map(c => Number(c?.type_id || c?.typeId || 0)));
    const basketProducts = typeof getBasketProducts === 'function' ? getBasketProducts() : [];
    basketProducts.forEach(prod => {
        const bpId = Number(prod.blueprint_type_id || prod.type_id || 0);
        if (bpId > 0 && !existingTypeIds.has(bpId)) {
            existingTypeIds.add(bpId);
            configs.push({
                type_id: bpId,
                product_type_id: Number(prod.product_type_id || 0) || bpId,
                type_name: prod.blueprint_name || `Blueprint #${bpId}`,
                product_name: prod.product_name || prod.blueprint_name || 'Product',
                level: 0,
                is_owned: false,
                user_owns: false,
                is_copy: true,
                runs_available: null,
                material_efficiency: 0,
                time_efficiency: 0,
                me: 0,
                te: 0,
            });
        }
    });

    return configs;
}

function getCraftCyclesSummaryForFinancialPlanner() {
    const payload = window.BLUEPRINT_DATA || {};
    if (payload.craft_cycles_summary && typeof payload.craft_cycles_summary === 'object') {
        return payload.craft_cycles_summary;
    }
    if (payload.craftCyclesSummary && typeof payload.craftCyclesSummary === 'object') {
        return payload.craftCyclesSummary;
    }
    return {};
}

function getMainBlueprintInfoForFinancialPlanner() {
    const payload = window.BLUEPRINT_DATA || {};
    const mainBp = payload.main_bp_info || payload.mainBpInfo;
    if (mainBp && typeof mainBp === 'object') {
        return mainBp;
    }
    return {};
}

function getBuildPlannerSlotOverview() {
    const payload = window.BLUEPRINT_DATA || {};
    const slotOverview = payload.slot_overview || payload.slotOverview;
    if (!slotOverview || typeof slotOverview !== 'object') {
        return { characters: [], summary: {} };
    }
    return {
        characters: Array.isArray(slotOverview.characters) ? slotOverview.characters : [],
        summary: slotOverview.summary && typeof slotOverview.summary === 'object'
            ? slotOverview.summary
            : {},
    };
}

function getBuildPlannerPlanningCap(row) {
    if (!row || typeof row !== 'object') {
        return 0;
    }
    const totalSlots = Number(row.totalSlots);
    const availableSlots = Number(row.availableSlots);
    const baseValue = Number.isFinite(totalSlots) && totalSlots > 0
        ? totalSlots
        : (Number.isFinite(availableSlots) ? availableSlots : 0);
    return Math.max(0, Math.min(CRAFT_BUILD_MAX_SLOTS, Math.floor(baseValue)));
}

function getBuildPlannerCharacterRows() {
    if (Array.isArray(characterSlots) && characterSlots.length > 0) {
        return characterSlots
            .map((row) => {
                const totalRaw = Number(
                    row?.total_manufacturing_slots ?? row?.manufacturing_slots
                );
                const availableRaw = Number(
                    row?.available_manufacturing_slots ?? row?.manufacturing_slots
                );
                const usedRaw = Number(
                    row?.used_manufacturing_slots
                    ?? (Number.isFinite(totalRaw) && Number.isFinite(availableRaw)
                        ? Math.max(0, totalRaw - availableRaw)
                        : 0)
                );
                const totalSlots = Number.isFinite(totalRaw) ? Math.max(0, Math.floor(totalRaw)) : null;
                const availableSlots = Number.isFinite(availableRaw) ? Math.max(0, Math.floor(availableRaw)) : null;
                const usedSlots = Number.isFinite(usedRaw) ? Math.max(0, Math.floor(usedRaw)) : null;
                return {
                    characterId: Number(row?.character_id || row?.characterId) || 0,
                    name: String(row?.character_name || row?.name || '').trim() || __('Unknown character'),
                    skillsMissing: Boolean(row?.skills_missing ?? row?.skillsMissing),
                    totalSlots,
                    availableSlots,
                    usedSlots,
                };
            })
            .filter((row) => row.characterId > 0);
    }

    const slotOverview = getBuildPlannerSlotOverview();
    return slotOverview.characters
        .map((row) => {
            const manufacturing = row?.manufacturing && typeof row.manufacturing === 'object'
                ? row.manufacturing
                : {};
            const totalRaw = Number(manufacturing.total);
            const availableRaw = Number(manufacturing.available);
            const usedRaw = Number(manufacturing.used);
            const totalSlots = Number.isFinite(totalRaw) ? Math.max(0, Math.floor(totalRaw)) : null;
            const availableSlots = Number.isFinite(availableRaw) ? Math.max(0, Math.floor(availableRaw)) : null;
            const usedSlots = Number.isFinite(usedRaw) ? Math.max(0, Math.floor(usedRaw)) : null;
            return {
                characterId: Number(row?.character_id || row?.characterId) || 0,
                name: String(row?.name || '').trim() || __('Unknown character'),
                skillsMissing: Boolean(row?.skills_missing ?? row?.skillsMissing),
                totalSlots,
                availableSlots,
                usedSlots,
            };
        })
        .filter((row) => row.characterId > 0);
}

function loadBuildPlannerSlotAssignmentsFromStorage() {
    const assignments = new Map();
    try {
        const raw = localStorage.getItem(getBuildPlannerSlotsStorageKey());
        if (!raw) {
            return assignments;
        }
        const parsed = JSON.parse(raw);
        if (!parsed || typeof parsed !== 'object') {
            return assignments;
        }
        Object.entries(parsed).forEach(([characterIdRaw, valueRaw]) => {
            const characterId = Number(characterIdRaw) || 0;
            const value = Number(valueRaw);
            if (!characterId || !Number.isFinite(value)) {
                return;
            }
            assignments.set(characterId, Math.max(0, Math.floor(value)));
        });
    } catch (error) {
        console.error('[CraftBP] Failed to load build slot assignments', error);
    }
    return assignments;
}

function saveBuildPlannerSlotAssignmentsToStorage() {
    const payload = {};
    CRAFT_BUILD_PLANNER_STATE.slotAssignments.forEach((value, characterId) => {
        const numericCharacterId = Number(characterId) || 0;
        if (!numericCharacterId) {
            return;
        }
        payload[String(numericCharacterId)] = Math.max(0, Math.floor(Number(value) || 0));
    });
    try {
        localStorage.setItem(getBuildPlannerSlotsStorageKey(), JSON.stringify(payload));
    } catch (error) {
        console.error('[CraftBP] Failed to persist build slot assignments', error);
    }
}

function clampBuildPlannerSlotValue(value, maxValue) {
    const upperBound = Math.max(0, Math.floor(Number(maxValue) || 0));
    return clampInt(value, 0, upperBound);
}

function ensureBuildPlannerSlotAssignments(rows) {
    const signature = JSON.stringify(
        (Array.isArray(rows) ? rows : []).map((row) => [
            Number(row.characterId) || 0,
            row.availableSlots == null ? null : Number(row.availableSlots),
            row.totalSlots == null ? null : Number(row.totalSlots),
            row.usedSlots == null ? null : Number(row.usedSlots),
            Boolean(row.skillsMissing),
        ])
    );

    if (signature === CRAFT_BUILD_PLANNER_STATE.rowsSignature) {
        return;
    }

    const storedAssignments = loadBuildPlannerSlotAssignmentsFromStorage();
    const nextAssignments = new Map();

    (Array.isArray(rows) ? rows : []).forEach((row) => {
        const characterId = Number(row.characterId) || 0;
        const maxSlots = getBuildPlannerPlanningCap(row);
        if (!characterId) {
            return;
        }
        const storedValue = storedAssignments.get(characterId);
        const defaultValue = Math.max(
            0,
            Math.min(
                maxSlots,
                Math.floor(Number(row.availableSlots) || 0)
            )
        );
        nextAssignments.set(
            characterId,
            clampBuildPlannerSlotValue(storedValue == null ? defaultValue : storedValue, maxSlots)
        );
    });

    CRAFT_BUILD_PLANNER_STATE.rowsSignature = signature;
    CRAFT_BUILD_PLANNER_STATE.renderedSignature = '';
    CRAFT_BUILD_PLANNER_STATE.slotAssignments = nextAssignments;
    saveBuildPlannerSlotAssignmentsToStorage();
}

function getBuildPlannerAssignedSlotsTotal(rows = null) {
    const resolvedRows = Array.isArray(rows) ? rows : getBuildPlannerCharacterRows();
    const rowsById = new Map(resolvedRows.map((row) => [row.characterId, row]));
    let total = 0;
    CRAFT_BUILD_PLANNER_STATE.slotAssignments.forEach((value, characterId) => {
        const row = rowsById.get(Number(characterId) || 0);
        if (!row) {
            return;
        }
        const maxSlots = getBuildPlannerPlanningCap(row);
        total += clampBuildPlannerSlotValue(value, maxSlots);
    });
    return total;
}

function buildPlannerItemIsActive(typeId, contextsByProductType) {
    const numericTypeId = Number(typeId) || 0;
    if (!numericTypeId) {
        return false;
    }
    const context = contextsByProductType.get(numericTypeId);
    if (!context) {
        return true;
    }
    return Boolean(context.active);
}

function collectBuildPlannerItems() {
    const payload = window.BLUEPRINT_DATA || {};
    const contextsByProductType = buildBlueprintUsageContextByProductType();
    const aggregated = new Map();
    const finalProductTypeId = Number(payload.product_type_id || payload.productTypeId || 0) || 0;
    const finalProductQty = Math.max(0, Math.ceil(Number(payload.final_product_qty || payload.finalProductQty || 0))) || 0;
    const outputQtyPerRun = Math.max(1, Math.ceil(Number(payload.output_qty_per_run || payload.outputQtyPerRun || 1))) || 1;
    const finalProductName = getCraftFinalProductLabel();

    const addItem = ({ typeId, typeName, totalNeeded, producedPerRun, depth }) => {
        const numericTypeId = Number(typeId) || 0;
        const neededQty = Math.max(0, Math.ceil(Number(totalNeeded) || 0));
        const perRunQty = Math.max(1, Math.ceil(Number(producedPerRun) || 0));
        if (!numericTypeId || neededQty <= 0) {
            return;
        }

        const existing = aggregated.get(numericTypeId) || {
            typeId: numericTypeId,
            typeName: String(typeName || '').trim() || `Type ${numericTypeId}`,
            totalNeeded: 0,
            producedPerRun: perRunQty,
            depth: Number(depth) || 0,
            context: contextsByProductType.get(numericTypeId) || null,
        };
        existing.totalNeeded += neededQty;
        existing.producedPerRun = perRunQty;
        existing.depth = Math.max(existing.depth, Number(depth) || 0);
        if (!existing.context) {
            existing.context = contextsByProductType.get(numericTypeId) || null;
        }
        aggregated.set(numericTypeId, existing);
    };

    const basketProducts = typeof getBasketProducts === 'function' ? getBasketProducts() : [];
    if (basketProducts.length > 0) {
        basketProducts.forEach((prod) => {
            const prodTypeId = Number(prod.product_type_id || prod.type_id || 0);
            const runs = Math.max(1, Number(prod.runs) || 1);
            const outputQty = Math.max(1, Number(prod.output_qty || prod.final_product_qty) || runs);
            const perRunQty = Math.max(1, Math.round(outputQty / runs) || 1);
            const name = prod.product_name || prod.blueprint_name || `Product #${prodTypeId}`;
            const runsLabel = `${formatInteger(runs)} ${runs === 1 ? __('run') : __('runs')}`;
            const fullName = `${name} (${runsLabel})`;
            if (prodTypeId > 0 && outputQty > 0) {
                addItem({
                    typeId: prodTypeId,
                    typeName: fullName,
                    totalNeeded: outputQty,
                    producedPerRun: perRunQty,
                    depth: 0,
                });
            }
        });
    } else if (finalProductTypeId && finalProductQty > 0) {
        addItem({
            typeId: finalProductTypeId,
            typeName: finalProductName,
            totalNeeded: finalProductQty,
            producedPerRun: outputQtyPerRun,
            depth: 0,
        });
    }

    const walk = (nodes, depth) => {
        (Array.isArray(nodes) ? nodes : []).forEach((node) => {
            const typeId = Number(node?.type_id || node?.typeId) || 0;
            if (!typeId) {
                return;
            }

            const children = Array.isArray(node?.sub_materials)
                ? node.sub_materials
                : (Array.isArray(node?.subMaterials) ? node.subMaterials : []);
            const producedPerRun = Math.max(
                1,
                Math.ceil(Number(node?.produced_per_cycle ?? node?.producedPerCycle ?? 0) || 0)
            ) || 1;
            const isCraftable = children.length > 0 || Boolean(
                node?.cycles != null
                || node?.produced_per_cycle != null
                || node?.producedPerCycle != null
                || node?.total_produced != null
                || node?.totalProduced != null
            );

            if (!isCraftable) {
                return;
            }

            if (getTreeSwitchModeForType(typeId) !== 'prod') {
                return;
            }

            if (!buildPlannerItemIsActive(typeId, contextsByProductType)) {
                return;
            }

            addItem({
                typeId,
                typeName: String(node?.type_name || node?.typeName || '').trim(),
                totalNeeded: node?.quantity ?? node?.qty ?? 0,
                producedPerRun,
                depth,
            });

            if (children.length > 0) {
                walk(children, depth + 1);
            }
        });
    };

    walk(payload.materials_tree, 1);

    return Array.from(aggregated.values())
        .map((item) => {
            const requiredRuns = Math.max(1, Math.ceil(item.totalNeeded / item.producedPerRun));
            const totalProduced = requiredRuns * item.producedPerRun;
            return {
                ...item,
                requiredRuns,
                totalProduced,
                surplus: Math.max(0, totalProduced - item.totalNeeded),
            };
        })
        .sort((left, right) => {
            if (left.depth !== right.depth) {
                return right.depth - left.depth;
            }
            return String(left.typeName || '').localeCompare(String(right.typeName || ''), undefined, {
                sensitivity: 'base',
            });
        });
}

function buildPlannerRunDistribution(requiredRuns, slotsAvailable) {
    const runCount = Math.max(0, Math.floor(Number(requiredRuns) || 0));
    const slotCount = Math.max(0, Math.floor(Number(slotsAvailable) || 0));
    if (runCount <= 0 || slotCount <= 0) {
        return [];
    }
    const activeSlots = Math.min(runCount, slotCount);
    const baseRuns = Math.floor(runCount / activeSlots);
    const remainder = runCount % activeSlots;
    return Array.from({ length: activeSlots }, (_, index) => baseRuns + (index < remainder ? 1 : 0));
}

function formatBuildPlannerRunSplit(distribution) {
    if (!Array.isArray(distribution) || distribution.length === 0) {
        return __('No slots selected');
    }

    const countsByRuns = new Map();
    distribution.forEach((runs) => {
        const numericRuns = Math.max(0, Math.floor(Number(runs) || 0));
        if (!numericRuns) {
            return;
        }
        countsByRuns.set(numericRuns, (countsByRuns.get(numericRuns) || 0) + 1);
    });

    return Array.from(countsByRuns.entries())
        .sort((left, right) => right[0] - left[0])
        .map(([runs, slotCount]) => {
            const slotLabel = slotCount === 1 ? __('slot') : __('slots');
            const runLabel = runs === 1 ? __('run') : __('runs');
            return `${formatInteger(slotCount)} ${slotLabel} @ ${formatInteger(runs)} ${runLabel}`;
        })
        .join(' | ');
}

function renderBuildPlannerSlotControls(rows) {
    const container = document.getElementById('buildSlotCharacters');
    if (!container) {
        return;
    }

    const signature = JSON.stringify(
        (Array.isArray(rows) ? rows : []).map((row) => [
            row.characterId,
            row.name,
            row.totalSlots,
            row.availableSlots,
            row.usedSlots,
            row.skillsMissing,
            CRAFT_BUILD_PLANNER_STATE.slotAssignments.get(row.characterId) || 0,
        ]).concat([
            // Cards show per-character job counts, so a new schedule re-renders.
            buildScheduleData && Array.isArray(buildScheduleData.jobs) ? buildScheduleData.jobs.length : 0,
            buildScheduleData ? Number(buildScheduleData.total_parallel_time_seconds) || 0 : 0,
        ])
    );

    if (signature === CRAFT_BUILD_PLANNER_STATE.renderedSignature) {
        return;
    }

    CRAFT_BUILD_PLANNER_STATE.renderedSignature = signature;

    if (!Array.isArray(rows) || rows.length === 0) {
        container.innerHTML = '';
        return;
    }

    // Jobs and completion per character from the last calculated schedule, so
    // each card leads with what matters: who, how many free slots, how much
    // work is assigned and when it finishes.
    const scheduleByCharacter = new Map();
    if (buildScheduleData && Array.isArray(buildScheduleData.jobs)) {
        const characterBySlot = new Map((buildScheduleData.slots || []).map((slot) => [slot.slot_id, Number(slot.character_id) || 0]));
        buildScheduleData.jobs.forEach((job) => {
            const characterId = characterBySlot.get(job.assigned_slot) || 0;
            if (!characterId) return;
            const entry = scheduleByCharacter.get(characterId) || { jobs: 0, endSeconds: 0 };
            entry.jobs += 1;
            entry.endSeconds = Math.max(entry.endSeconds, Number(job.end_time_seconds) || 0);
            scheduleByCharacter.set(characterId, entry);
        });
    }

    container.innerHTML = rows.map((row) => {
        const availableSlots = Math.max(0, Math.floor(Number(row.availableSlots) || 0));
        const totalSlots = row.totalSlots == null ? null : Math.max(0, Math.floor(Number(row.totalSlots) || 0));
        const usedSlots = row.usedSlots == null ? null : Math.max(0, Math.floor(Number(row.usedSlots) || 0));
        const planningCap = getBuildPlannerPlanningCap(row);
        const assignedSlots = clampBuildPlannerSlotValue(
            CRAFT_BUILD_PLANNER_STATE.slotAssignments.get(row.characterId) || 0,
            planningCap
        );
        const disabled = row.skillsMissing || planningCap <= 0;
        let statusText = '';
        if (row.skillsMissing && totalSlots == null) {
            statusText = __('Skills snapshot unavailable for this character.');
        } else if (totalSlots != null && usedSlots != null) {
            statusText = `${__('Free now')}: ${formatInteger(availableSlots)} / ${formatInteger(totalSlots)} | ${__('Busy')}: ${formatInteger(usedSlots)}`;
        } else {
            statusText = `${__('Free now')}: ${formatInteger(availableSlots)}`;
        }

        const scheduled = scheduleByCharacter.get(row.characterId);
        const scheduleLine = scheduled
            ? `${formatInteger(scheduled.jobs)} ${__('job(s) assigned')} · ${__('done in')} ${formatTimeDuration(scheduled.endSeconds)}`
            : '';

        return `
            <div class="craft-build-slot-card${disabled ? ' is-unavailable' : ''}">
                <div class="d-flex align-items-start justify-content-between gap-2">
                    <div class="min-w-0">
                        <div class="fw-semibold text-truncate">${escapeHtml(row.name)}</div>
                        ${scheduleLine ? `<div class="small text-muted">${escapeHtml(scheduleLine)}</div>` : ''}
                    </div>
                    <span class="badge ${availableSlots > 0 ? 'bg-success-subtle text-success' : 'bg-secondary-subtle text-secondary'}" title="${escapeHtml(__('Free manufacturing slots now'))}">
                        ${formatInteger(availableSlots)} ${escapeHtml(__('free'))}
                    </span>
                </div>
                <div class="input-group input-group-sm mt-2">
                    <span class="input-group-text">${escapeHtml(__('Use'))}</span>
                    <input
                        type="number"
                        class="form-control text-end"
                        min="0"
                        max="${planningCap}"
                        step="1"
                        value="${assignedSlots}"
                        data-build-slot-character-id="${row.characterId}"
                        ${disabled ? 'disabled' : ''}
                    >
                    <span class="input-group-text">/ ${formatInteger(planningCap)}</span>
                </div>
                <details class="small text-muted mt-1">
                    <summary>${escapeHtml(__('Slot details'))}</summary>
                    ${escapeHtml(statusText)}
                </details>
            </div>
        `;
    }).join('');

    container.querySelectorAll('input[data-build-slot-character-id]').forEach((input) => {
        const syncValue = () => {
            const characterId = Number(input.getAttribute('data-build-slot-character-id')) || 0;
            const row = rows.find((entry) => entry.characterId === characterId);
            if (!characterId || !row) {
                return;
            }
            const nextValue = clampBuildPlannerSlotValue(input.value, getBuildPlannerPlanningCap(row));
            input.value = String(nextValue);
            CRAFT_BUILD_PLANNER_STATE.slotAssignments.set(characterId, nextValue);
            saveBuildPlannerSlotAssignmentsToStorage();
            updateBuildPlannerOutputs(rows);
            if (buildScheduleData) {
                showScheduleNotice('Slot selection changed. Recalculate schedule to refresh the timeline.');
            }
            scheduleCraftUiStateSave();
        };
        input.addEventListener('input', syncValue);
        input.addEventListener('change', syncValue);
    });
}

function updateBuildPlannerStatus(rows, items, availableSlots, assignedSlots, planningCapacity) {
    const alertEl = document.getElementById('buildSlotSelectionAlert');
    if (!alertEl) {
        return;
    }

    const missingSkillCount = (Array.isArray(rows) ? rows : []).filter((row) => row.skillsMissing).length;
    let message = '';
    let variantClass = 'alert-info';

    if (!Array.isArray(rows) || rows.length === 0) {
        message = __('No Indy Hub characters are available for manufacturing planning.');
        variantClass = 'alert-warning';
    } else if (!Array.isArray(items) || items.length === 0) {
        message = __('Switch items to Produce in the tree to populate the build planner.');
    } else if (planningCapacity <= 0) {
        message = __('No manufacturing slots are available for planning on your tracked characters.');
        variantClass = 'alert-warning';
    } else if (availableSlots <= 0) {
        message = __('No manufacturing slots are currently free on your tracked characters.');
        variantClass = 'alert-warning';
    } else if (assignedSlots <= 0) {
        message = __('Select how many slots you want to allocate to this build.');
        variantClass = 'alert-warning';
    } else if (missingSkillCount > 0) {
        message = `${formatInteger(missingSkillCount)} ${missingSkillCount === 1 ? __('character has') : __('characters have')} ${__('no current skill snapshot loaded.')}`;
    } else if (assignedSlots > availableSlots) {
        message = __('Planned slots exceed currently free slots. The schedule will be treated as future capacity planning.');
    }

    if (!message) {
        alertEl.className = 'alert d-none';
        alertEl.textContent = '';
        return;
    }

    alertEl.className = `alert ${variantClass} mb-3`;
    alertEl.textContent = message;
}

function updateBuildPlannerOutputs(rows = null) {
    const resolvedRows = Array.isArray(rows) ? rows : getBuildPlannerCharacterRows();
    const items = collectBuildPlannerItems();
    const availableSlots = resolvedRows.reduce(
        (total, row) => total + Math.max(0, Math.floor(Number(row.availableSlots) || 0)),
        0
    );
    const planningCapacity = resolvedRows.reduce(
        (total, row) => total + getBuildPlannerPlanningCap(row),
        0
    );
    const assignedSlots = getBuildPlannerAssignedSlotsTotal(resolvedRows);
    const totalRuns = items.reduce((total, item) => total + (Number(item.requiredRuns) || 0), 0);

    const body = document.getElementById('buildPlannerBody');
    const emptyState = document.getElementById('buildPlannerEmptyState');
    const tableWrapper = body ? body.closest('.table-responsive') : null;

    const setText = (id, value) => {
        const element = document.getElementById(id);
        if (element) {
            element.textContent = value;
        }
    };

    setText('buildPlannerItemCount', formatInteger(items.length));
    setText('buildPlannerBuildCount', formatInteger(items.length));
    setText('buildPlannerAvailableSlots', formatInteger(availableSlots));
    setText('buildPlannerUsedSlots', formatInteger(assignedSlots));
    setText('buildPlannerPlannedSlots', formatInteger(planningCapacity));
    setText('buildPlannerRunCount', formatInteger(totalRuns));

    let peakLoad = 0;
    const rowsHtml = items.map((item) => {
        const slotsUsed = assignedSlots > 0 ? Math.min(assignedSlots, item.requiredRuns) : 0;
        const distribution = buildPlannerRunDistribution(item.requiredRuns, slotsUsed);
        const maxRunsPerSlot = distribution.length > 0 ? Math.max.apply(null, distribution) : 0;
        peakLoad = Math.max(peakLoad, maxRunsPerSlot);

        const context = item.context || null;
        const sourceLabel = context ? getBlueprintSourceInfo(context).label : __('Blueprint selected');
        const itemClasses = Number(item.typeId) === getProductTypeIdValue() ? 'table-primary' : '';
        const slotSplitText = formatBuildPlannerRunSplit(distribution);
        const surplusText = item.surplus > 0
            ? ` <span class="badge bg-success-subtle text-success fw-semibold ms-2">+${formatInteger(item.surplus)}</span>`
            : '';

        return `
            <tr class="${itemClasses}" data-type-id="${item.typeId}">
                <td>
                    <div class="d-flex align-items-center gap-2">
                        <img src="https://images.evetech.net/types/${item.typeId}/icon?size=32" alt="${escapeHtml(item.typeName)}" class="rounded eve-type-icon eve-type-icon--30" onerror="this.style.display='none';">
                        <div class="min-w-0">
                            <span class="small fw-semibold d-block">${escapeHtml(item.typeName)}</span>
                            <span class="small text-muted d-block">${escapeHtml(sourceLabel)}</span>
                        </div>
                    </div>
                </td>
                <td class="text-end text-xs fw-semibold">${formatInteger(item.totalNeeded)}${surplusText}</td>
                <td class="text-end text-xs">${formatInteger(item.producedPerRun)}</td>
                <td class="text-end text-xs fw-semibold">${formatInteger(item.requiredRuns)}</td>
                <td class="text-end text-xs">${formatInteger(slotsUsed)}</td>
                <td class="text-end text-xs">${formatInteger(maxRunsPerSlot)}</td>
                <td class="text-xs craft-build-run-split">${escapeHtml(slotSplitText)}</td>
            </tr>
        `;
    }).join('');

    setText('buildPlannerPeakLoad', formatInteger(peakLoad));
    updateBuildPlannerStatus(
        resolvedRows,
        items,
        availableSlots,
        assignedSlots,
        planningCapacity
    );

    if (!body || !emptyState || !tableWrapper) {
        return;
    }

    if (items.length === 0) {
        body.innerHTML = '';
        emptyState.classList.remove('d-none');
        tableWrapper.classList.add('d-none');
        return;
    }

    body.innerHTML = rowsHtml;
    emptyState.classList.add('d-none');
    tableWrapper.classList.remove('d-none');
}

function updateBuildTabFromState() {
    const buildPane = document.getElementById('build-pane');
    if (!buildPane) {
        return;
    }
    const rows = getBuildPlannerCharacterRows();
    ensureBuildPlannerSlotAssignments(rows);
    renderBuildPlannerSlotControls(rows);
    updateBuildPlannerOutputs(rows);
}

function isProductPlannedForProduction(productTypeId) {
    const numericProductTypeId = Number(productTypeId) || 0;
    if (!numericProductTypeId) {
        return false;
    }
    const basketProducts = typeof getBasketProducts === 'function' ? getBasketProducts() : [];
    if (basketProducts.some(p => Number(p.product_type_id || p.type_id) === numericProductTypeId || Number(p.blueprint_type_id) === numericProductTypeId)) {
        return true;
    }
    const mode = getTreeSwitchModeForType(numericProductTypeId);
    return mode === 'prod';
}

function ensureConfigureCardsForBasketProducts(configurePane) {
    if (!configurePane) return;
    const basketProducts = typeof getBasketProducts === 'function' ? getBasketProducts() : [];
    if (basketProducts.length <= 1) return;

    let targetGrid = configurePane.querySelector('.craft-config-level .craft-config-items-grid');
    if (!targetGrid) return;

    basketProducts.forEach((prod) => {
        const bpId = Number(prod.blueprint_type_id || prod.type_id || 0);
        const prodTypeId = Number(prod.product_type_id || 0) || bpId;
        if (!bpId) return;

        let existingCard = configurePane.querySelector(`.craft-bp-card[data-blueprint-type-id="${bpId}"]`);
        if (!existingCard) {
            const card = document.createElement('div');
            card.className = 'craft-bp-card card h-100';
            card.setAttribute('data-blueprint-type-id', String(bpId));
            card.setAttribute('data-product-type-id', String(prodTypeId));
            card.setAttribute('data-blueprint-owned', 'false');
            card.setAttribute('data-blueprint-not-owned', 'true');
            const name = escapeHtml(prod.blueprint_name || `Blueprint #${bpId}`);
            card.innerHTML = `
                <div class="card-header text-center py-1 bg-warning bg-opacity-10">
                    <img src="https://images.evetech.net/types/${bpId}/bp?size=128"
                        alt="${name}"
                        class="craft-bp-icon mx-auto d-block mb-1"
                        onerror="this.style.display='none';">
                    <span class="badge bg-secondary w-100 mb-1" style="font-size: 0.75rem;">
                        <i class="fas fa-layer-group me-1"></i>${__('Basket Item')}
                    </span>
                </div>
                <div class="card-body p-2">
                    <h6 class="card-title text-center fw-bold mb-2" style="min-height: 2rem; font-size: 0.95rem;">${name}</h6>
                    <div class="craft-efficiency-controls mb-2">
                        <div class="d-flex gap-1" style="align-items: flex-start;">
                            <div style="flex: 1; min-width: 0;">
                                <label class="form-label small fw-bold text-uppercase text-muted" style="font-size: 0.65rem; margin-bottom: 0.25rem;">
                                    <i class="fas fa-cubes me-1"></i>ME
                                </label>
                                <input type="number"
                                        name="me_${bpId}"
                                        value="0"
                                        min="0"
                                        max="10"
                                        class="form-control form-control-sm text-center fw-bold bp-me-input"
                                        style="font-size: 0.9rem; padding: 0.3rem">
                            </div>
                            <div style="flex: 1; min-width: 0;">
                                <label class="form-label small fw-bold text-uppercase text-muted" style="font-size: 0.65rem; margin-bottom: 0.25rem;">
                                    <i class="fas fa-clock me-1"></i>TE
                                </label>
                                <input type="number"
                                        name="te_${bpId}"
                                        value="0"
                                        min="0"
                                        max="20"
                                        class="form-control form-control-sm text-center fw-bold bp-te-input"
                                        style="font-size: 0.9rem; padding: 0.3rem">
                            </div>
                        </div>
                    </div>
                    <div class="form-check form-switch mt-2 mb-2">
                        <input class="form-check-input bp-use-input"
                                type="checkbox"
                                role="switch"
                                id="bpUse${bpId}"
                                name="usebp_${bpId}"
                                data-blueprint-type-id="${bpId}"
                                data-product-type-id="${prodTypeId}"
                                checked>
                        <label class="form-check-label small fw-semibold" for="bpUse${bpId}">${__('Use this BP')}</label>
                    </div>
                </div>
            `;
            targetGrid.appendChild(card);
            const meInput = card.querySelector('.bp-me-input');
            const teInput = card.querySelector('.bp-te-input');
            const useInput = card.querySelector('.bp-use-input');
            [meInput, teInput, useInput].forEach(inp => {
                if (inp) {
                    inp.addEventListener('change', () => scheduleLiveCraftPayloadRefresh('change'));
                }
            });
        }
    });
}

function syncConfigureCardFromSelectedContracts(blueprintTypeId) {
    const numericBlueprintTypeId = Number(blueprintTypeId) || 0;
    if (!numericBlueprintTypeId) {
        return;
    }

    const useInput = document.querySelector(`#configure-pane input.bp-use-input[data-blueprint-type-id="${numericBlueprintTypeId}"]`);
    const meInput = document.querySelector(`#configure-pane input[name="me_${numericBlueprintTypeId}"]`);
    const teInput = document.querySelector(`#configure-pane input[name="te_${numericBlueprintTypeId}"]`);
    if (!useInput) {
        return;
    }

    const selectedOffers = getSelectedContractOffersForBlueprint(numericBlueprintTypeId);
    if (selectedOffers.length === 0) {
        if (useInput.dataset.contractDriven === 'true') {
            useInput.checked = false;
            useInput.dataset.contractDriven = 'false';
            useInput.dispatchEvent(new Event('change', { bubbles: true }));
        }
        return;
    }

    const primaryOffer = selectedOffers[0];
    if (!useInput.disabled) {
        useInput.checked = true;
        useInput.dataset.contractDriven = 'true';
        useInput.dispatchEvent(new Event('change', { bubbles: true }));
    }
    if (meInput) {
        meInput.value = String(Math.max(0, Math.min(Number(primaryOffer.me) || 0, 10)));
        meInput.dispatchEvent(new Event('input', { bubbles: true }));
    }
    if (teInput) {
        teInput.value = String(Math.max(0, Math.min(Number(primaryOffer.te) || 0, 20)));
        teInput.dispatchEvent(new Event('input', { bubbles: true }));
    }
}

function syncConfigureVisibilityWithPlan() {
    const configurePane = document.getElementById('configure-pane');
    if (!configurePane) {
        return;
    }

    ensureConfigureCardsForBasketProducts(configurePane);

    const configs = getBlueprintConfigsForFinancialPlanner();
    const basketProducts = typeof getBasketProducts === 'function' ? getBasketProducts() : [];
    let anyUseChanged = false;

    configurePane.querySelectorAll('.craft-bp-card[data-blueprint-type-id]').forEach((card) => {
        const blueprintTypeId = Number(card.getAttribute('data-blueprint-type-id')) || 0;
        const productTypeId = Number(card.getAttribute('data-product-type-id')) || 0;
        if (!productTypeId || !blueprintTypeId) {
            return;
        }
        const isPlannedForProduction = isProductPlannedForProduction(productTypeId);
        const notOwned = String(card.getAttribute('data-blueprint-not-owned') || '').trim().toLowerCase() === 'true';
        const isOwned = !notOwned
            || String(card.getAttribute('data-blueprint-owned') || '').trim().toLowerCase() === 'true'
            || String(card.getAttribute('data-owned-bpc') || '').trim().toLowerCase() === 'true'
            || String(card.getAttribute('data-owned-bpo') || '').trim().toLowerCase() === 'true'
            || (function() {
                const bp = configs.find((c) => Number(c.type_id || c.typeId) === blueprintTypeId);
                return Boolean(bp && (bp.is_owned || bp.user_owns || bp.isOwned));
            })();
        const hasSelectedContracts = getSelectedContractOffersForBlueprint(blueprintTypeId).length > 0;
        const isBasketProduct = basketProducts.some(p => Number(p.blueprint_type_id || p.type_id) === blueprintTypeId || (p.product_type_id && Number(p.product_type_id) === productTypeId));
        const keepVisible = (isPlannedForProduction && isOwned) || isBasketProduct;
        card.classList.toggle('d-none', !keepVisible);
        const useInput = card.querySelector('input.bp-use-input[data-blueprint-type-id]');
        if (useInput) {
            if (useInput.checked && !isPlannedForProduction && !isBasketProduct) {
                useInput.checked = false;
                useInput.dataset.contractDriven = 'false';
                anyUseChanged = true;
            } else if (useInput.checked && !isOwned && !hasSelectedContracts && !isBasketProduct) {
                useInput.checked = false;
                useInput.dataset.contractDriven = 'false';
                anyUseChanged = true;
            } else if (!useInput.checked && isPlannedForProduction && (isOwned || isBasketProduct) && !useInput.disabled && useInput.dataset.userExplicitlyUnchecked !== 'true') {
                useInput.checked = true;
                anyUseChanged = true;
            }
        }
    });

    if (anyUseChanged && typeof saveMETEToLocalStorage === 'function') {
        saveMETEToLocalStorage();
    }

    configurePane.querySelectorAll('.craft-config-items-grid').forEach((grid) => {
        const visibleCards = grid.querySelectorAll('.craft-bp-card:not(.d-none)');
        const levelContainer = grid.closest('.craft-config-level');
        if (levelContainer) {
            levelContainer.classList.toggle('d-none', visibleCards.length === 0);
        }
    });
}
window.syncConfigureVisibilityWithPlan = syncConfigureVisibilityWithPlan;

function renderConfigureBoughtBpcsSection() {
    const sectionEl = document.getElementById('configureBoughtBpcsSection');
    const emptyEl = document.getElementById('configureBoughtBpcsEmpty');
    const listEl = document.getElementById('configureBoughtBpcsList');
    if (!sectionEl || !emptyEl || !listEl) {
        return;
    }

    pruneSelectedContractsToCurrentProductionPlan();

    const blueprintNameMap = getBlueprintNameMapFromConfigPane();
    const bundlesByContractId = new Map();
    CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.forEach((offerMap, blueprintTypeId) => {
        if (!(offerMap instanceof Map) || offerMap.size === 0) {
            return;
        }
        const numericBlueprintTypeId = Number(blueprintTypeId) || 0;
        const blueprintName = String(
            blueprintNameMap.get(numericBlueprintTypeId) || `Blueprint ${numericBlueprintTypeId}`
        ).trim();
        offerMap.forEach((offer) => {
            const contractId = Number(offer?.contract_id) || 0;
            if (!contractId) {
                return;
            }
            if (!bundlesByContractId.has(contractId)) {
                bundlesByContractId.set(contractId, {
                    contractId,
                    title: String(offer?.title || '').trim(),
                    totalPrice: Math.max(0, Number(offer?.price_total) || 0),
                    totalRuns: 0,
                    selectedAt: Number(offer?.selected_at) || 0,
                    componentsByBlueprintType: new Map(),
                });
            }

            const bundle = bundlesByContractId.get(contractId);
            const runs = Math.max(1, Number(offer?.runs) || 1);
            bundle.totalRuns += runs;
            if (bundle.totalPrice <= 0 && Number(offer?.price_total) > 0) {
                bundle.totalPrice = Math.max(0, Number(offer?.price_total) || 0);
            }
            const selectedAt = Number(offer?.selected_at) || 0;
            if (selectedAt > 0 && (bundle.selectedAt <= 0 || selectedAt < bundle.selectedAt)) {
                bundle.selectedAt = selectedAt;
            }
            bundle.componentsByBlueprintType.set(numericBlueprintTypeId, {
                blueprintTypeId: numericBlueprintTypeId,
                blueprintName,
                runs,
                me: Number(offer?.me) || 0,
                te: Number(offer?.te) || 0,
            });
        });
    });

    const rows = Array.from(bundlesByContractId.values()).map((bundle) => {
        const components = Array.from(bundle.componentsByBlueprintType.values()).sort(
            (left, right) => String(left.blueprintName).localeCompare(String(right.blueprintName), undefined, { sensitivity: 'base' })
        );
        const coverageSummary = components
            .map((component) => `${component.blueprintName} (${formatInteger(component.runs)}r, ME ${formatInteger(component.me)}, TE ${formatInteger(component.te)})`)
            .join(', ');
        return {
            ...bundle,
            components,
            coverageSummary,
        };
    });
    rows.sort((left, right) => {
        const leftSelectedAt = Number(left.selectedAt) || 0;
        const rightSelectedAt = Number(right.selectedAt) || 0;
        if (leftSelectedAt !== rightSelectedAt) {
            return leftSelectedAt - rightSelectedAt;
        }
        return Number(left.contractId) - Number(right.contractId);
    });
    listEl.innerHTML = '';

    if (rows.length === 0) {
        emptyEl.classList.remove('d-none');
        listEl.classList.add('d-none');
        return;
    }

    emptyEl.classList.add('d-none');
    listEl.classList.remove('d-none');

    rows.forEach((entry) => {
        const wrapper = document.createElement('section');
        wrapper.className = 'card border-0 bg-body-tertiary';
        wrapper.innerHTML = `
            <div class="card-body py-2">
                <div class="d-flex flex-wrap justify-content-between align-items-start gap-2">
                    <div>
                        <h6 class="mb-1">${escapeHtml(__('Contract'))} #${formatInteger(entry.contractId)}</h6>
                        <div class="small text-muted">
                            ${escapeHtml(__('BPC types'))}: <strong>${formatInteger(entry.components.length)}</strong>
                            - ${escapeHtml(__('Runs'))}: <strong>${formatInteger(entry.totalRuns)}</strong>
                            - ${escapeHtml(__('Price'))}: <strong>${formatPrice(entry.totalPrice)}</strong>
                        </div>
                        ${entry.title ? `<div class="small text-muted mt-1">${escapeHtml(entry.title)}</div>` : ''}
                        <div class="small text-muted mt-1">
                            ${escapeHtml(__('Covers'))}: ${escapeHtml(entry.coverageSummary || '-')}
                        </div>
                        <div class="small text-muted mt-1">
                            ${escapeHtml(__('Selected'))}: ${escapeHtml(formatDateTimeShort(Number(entry.selectedAt) || 0))}
                        </div>
                    </div>
                    <button type="button" class="btn btn-outline-danger btn-sm" data-configure-remove-bpc="1">
                        ${escapeHtml(__('Remove'))}
                    </button>
                </div>
            </div>
        `;
        const removeBtn = wrapper.querySelector('button[data-configure-remove-bpc="1"]');
        if (removeBtn) {
            removeBtn.addEventListener('click', () => {
                const affectedBlueprintTypeIds = removeSelectedContractPack(entry.contractId);
                if (affectedBlueprintTypeIds.length === 0) {
                    return;
                }
                Array.from(new Set(affectedBlueprintTypeIds)).forEach((affectedTypeId) => {
                    syncConfigureCardFromSelectedContracts(affectedTypeId);
                });
                saveSelectedBpcContractsToStorage();
                refreshTabsAfterStateChange({ forceNeeded: true });
            });
        }
        listEl.appendChild(wrapper);
    });
}

function collectBlueprintCopyDeficits() {
    return getCanonicalBpcCoverageRows();
}

function collectMissingBlueprintCopyRows(deficitsOverride = null) {
    const deficits = Array.isArray(deficitsOverride)
        ? deficitsOverride
        : collectBlueprintCopyDeficits();
    return deficits
        .filter((row) => Number(row.deficitRuns) > 0)
        .map((row) => ({
            typeId: row.blueprintTypeId,
            typeName: row.blueprintName,
            quantity: Math.max(1, Number(row.deficitRuns) || 0),
            marketGroup: __('Blueprint Copies'),
            rowKind: 'bpc',
            rowKey: `bpc-missing:${row.blueprintTypeId}`,
        }));
}

function collectSelectedBlueprintContractRows(deficitsOverride = null) {
    pruneSelectedContractsToCurrentProductionPlan();
    const plannedBlueprintTypeIds = getPlannedBlueprintTypeIdsForContracts();
    const rows = [];
    const blueprintNameMap = getBlueprintNameMapFromConfigPane();
    const bundlesByContractId = new Map();

    CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.forEach((offerMap, blueprintTypeId) => {
        const numericBlueprintTypeId = Number(blueprintTypeId) || 0;
        if (plannedBlueprintTypeIds.size > 0 && !plannedBlueprintTypeIds.has(numericBlueprintTypeId)) {
            return;
        }
        if (!(offerMap instanceof Map) || offerMap.size === 0) {
            return;
        }

        offerMap.forEach((offer, contractId) => {
            const numericContractId = Number(contractId) || 0;
            if (!numericContractId) {
                return;
            }
            const blueprintName = String(
                blueprintNameMap.get(numericBlueprintTypeId)
                || `Blueprint ${numericBlueprintTypeId}`
            ).trim();
            const runs = Math.max(1, Number(offer.runs) || 1);
            const totalPrice = Math.max(0, Number(offer.price_total) || 0);
            if (!bundlesByContractId.has(numericContractId)) {
                bundlesByContractId.set(numericContractId, {
                    contractId: numericContractId,
                    title: String(offer?.title || '').trim(),
                    totalPrice,
                    selectedAt: Number(offer?.selected_at) || 0,
                    totalRuns: 0,
                    representativeTypeId: numericBlueprintTypeId,
                    byBlueprintType: new Map(),
                });
            }

            const bundle = bundlesByContractId.get(numericContractId);
            bundle.totalRuns += runs;
            if (totalPrice > 0 && bundle.totalPrice <= 0) {
                bundle.totalPrice = totalPrice;
            }
            const offerSelectedAt = Number(offer?.selected_at) || 0;
            if (offerSelectedAt > 0 && (bundle.selectedAt <= 0 || offerSelectedAt < bundle.selectedAt)) {
                bundle.selectedAt = offerSelectedAt;
            }
            if (!bundle.representativeTypeId) {
                bundle.representativeTypeId = numericBlueprintTypeId;
            }
            bundle.byBlueprintType.set(numericBlueprintTypeId, {
                blueprintTypeId: numericBlueprintTypeId,
                blueprintName,
                runs,
                me: Number(offer.me) || 0,
                te: Number(offer.te) || 0,
            });
        });
    });

    Array.from(bundlesByContractId.values()).forEach((bundle) => {
        const components = Array.from(bundle.byBlueprintType.values()).sort(
            (left, right) => String(left.blueprintName).localeCompare(String(right.blueprintName), undefined, { sensitivity: 'base' })
        );
        if (components.length === 0) {
            return;
        }

        const componentNames = components.map((component) => component.blueprintName);
        const previewNames = componentNames.slice(0, 2).join(', ');
        const moreCount = Math.max(0, componentNames.length - 2);
        const componentSuffix = moreCount > 0
            ? `${previewNames} (+${moreCount})`
            : previewNames;
        const typeName = `${__('Contract')} #${bundle.contractId} (${componentSuffix})`;

        rows.push({
            typeId: Number(bundle.representativeTypeId) || Number(components[0].blueprintTypeId) || 0,
            typeName,
            quantity: 1,
            marketGroup: __('Blueprint Copies'),
            rowKind: 'bpc',
            rowKey: `bpc-contract:${bundle.contractId}`,
            unitPrice: Math.max(0, Number(bundle.totalPrice) || 0),
        });
    });

    rows.sort((left, right) => String(left.typeName).localeCompare(String(right.typeName), undefined, { sensitivity: 'base' }));
    return rows;
}

function getBlueprintConfigByTypeIdMap() {
    const map = new Map();
    getBlueprintConfigsForFinancialPlanner().forEach((bp) => {
        const blueprintTypeId = Number(bp?.type_id || bp?.typeId) || 0;
        if (!blueprintTypeId) {
            return;
        }
        map.set(blueprintTypeId, bp);
    });
    return map;
}

function pruneSelectedContractsToCurrentProductionPlan() {
    const configByTypeId = getBlueprintConfigByTypeIdMap();
    let changed = false;
    Array.from(CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.keys()).forEach((blueprintTypeId) => {
        const bp = configByTypeId.get(blueprintTypeId);
        const productTypeId = Number(bp?.product_type_id || bp?.productTypeId || 0) || 0;
        if (!bp || !productTypeId || !isProductPlannedForProduction(productTypeId)) {
            CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.delete(blueprintTypeId);
            syncConfigureCardFromSelectedContracts(blueprintTypeId);
            changed = true;
        }
    });
    if (changed) {
        saveSelectedBpcContractsToStorage();
    }
}

function isBpcOfferExpired(offer, nowMs = Date.now()) {
    const expiryMs = Date.parse(String(offer?.expires_at || '')) || 0;
    return expiryMs > 0 && expiryMs <= nowMs;
}

// Selected contracts are restored from storage and saved simulations, so they
// may have been accepted, withdrawn or expired since. Drop any that have
// expired, or that a successfully loaded snapshot for their blueprint no longer
// lists, so they never count toward coverage or cost. Returns dropped IDs.
function revalidateSelectedBpcContracts() {
    const dropped = [];
    const affectedBlueprintTypeIds = [];
    Array.from(CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.entries()).forEach(([blueprintTypeIdRaw, offerMap]) => {
        const blueprintTypeId = Number(blueprintTypeIdRaw) || 0;
        if (!(offerMap instanceof Map)) {
            return;
        }
        const liveKnown = CRAFT_BPC_CONTRACT_STATE.offersByBlueprintType.has(blueprintTypeId)
            && !CRAFT_BPC_CONTRACT_STATE.fetchErrorsByBlueprintType.has(blueprintTypeId);
        const liveIds = liveKnown
            ? new Set((CRAFT_BPC_CONTRACT_STATE.offersByBlueprintType.get(blueprintTypeId) || [])
                .map((offer) => Number(offer?.contract_id) || 0))
            : null;
        let changed = false;
        Array.from(offerMap.entries()).forEach(([contractIdRaw, offer]) => {
            const contractId = Number(contractIdRaw) || 0;
            if (isBpcOfferExpired(offer) || (liveIds && !liveIds.has(contractId))) {
                offerMap.delete(contractIdRaw);
                dropped.push(contractId);
                changed = true;
            }
        });
        if (offerMap.size === 0) {
            CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.delete(blueprintTypeIdRaw);
        }
        if (changed) {
            affectedBlueprintTypeIds.push(blueprintTypeId);
        }
    });
    if (dropped.length > 0) {
        affectedBlueprintTypeIds.forEach((blueprintTypeId) => syncConfigureCardFromSelectedContracts(blueprintTypeId));
        CRAFT_BPC_CONTRACT_STATE.droppedSelections = Array.from(
            new Set([...(CRAFT_BPC_CONTRACT_STATE.droppedSelections || []), ...dropped])
        );
        saveSelectedBpcContractsToStorage();
    }
    return Array.from(new Set(dropped));
}

function getCraftBpcContractsUrl() {
    return String(window.BLUEPRINT_DATA?.urls?.craft_bpc_contracts || '').trim();
}

async function fetchBuyBpcOffersForBlueprints(blueprintTypeIds, { force = false } = {}) {
    const endpoint = getCraftBpcContractsUrl();
    if (!endpoint) {
        return { errorCount: 0, fetched: false };
    }
    const uniqueIds = Array.from(new Set((Array.isArray(blueprintTypeIds) ? blueprintTypeIds : [])
        .map((id) => Number(id) || 0)
        .filter((id) => id > 0)));
    if (uniqueIds.length === 0) {
        return { errorCount: 0, fetched: false };
    }

    const idsToFetch = force
        ? uniqueIds
        : uniqueIds.filter(
            (id) => !CRAFT_BPC_CONTRACT_STATE.offersByBlueprintType.has(id)
                && !CRAFT_BPC_CONTRACT_STATE.fetchErrorsByBlueprintType.has(id)
        );
    if (idsToFetch.length === 0) {
        return { errorCount: 0, fetched: false };
    }

    const requestUrl = new URL(endpoint, window.location.origin);
    requestUrl.searchParams.set('blueprint_type_ids', idsToFetch.join(','));
    if (force) {
        requestUrl.searchParams.set('force', '1');
    }

    const controller = (typeof AbortController === 'function') ? new AbortController() : null;
    const timeoutHandle = controller
        ? window.setTimeout(() => controller.abort(), CRAFT_BPC_CONTRACT_REQUEST_TIMEOUT_MS)
        : null;

    let payload = {};
    try {
        const response = await fetch(requestUrl.toString(), {
            method: 'GET',
            credentials: 'same-origin',
            signal: controller ? controller.signal : undefined,
        });
        if (!response.ok) {
            let responseSnippet = '';
            try {
                responseSnippet = String(await response.text()).slice(0, 220);
            } catch (error) {
                responseSnippet = '';
            }
            throw new Error(`HTTP ${response.status}${responseSnippet ? `: ${responseSnippet}` : ''}`);
        }
        payload = await response.json();
    } finally {
        if (timeoutHandle !== null) {
            window.clearTimeout(timeoutHandle);
        }
    }
    const contractMap = payload && payload.contracts_by_blueprint && typeof payload.contracts_by_blueprint === 'object'
        ? payload.contracts_by_blueprint
        : {};
    const errorsMap = payload && payload.errors && typeof payload.errors === 'object'
        ? payload.errors
        : {};
    const cacheTtlSeconds = Math.max(0, Number(payload?.cache_ttl_seconds) || 0);
    const cachedAt = String(payload?.cached_at || payload?.fetched_at || '').trim();
    const expiresAt = String(payload?.expires_at || '').trim();
    const fetchedAt = String(payload?.fetched_at || '').trim();
    const isCached = Boolean(payload?.is_cached);
    CRAFT_BPC_CONTRACT_STATE.cachedAt = cachedAt;
    CRAFT_BPC_CONTRACT_STATE.expiresAt = expiresAt;
    CRAFT_BPC_CONTRACT_STATE.lastSynced = String(payload?.last_synced || '').trim();
    CRAFT_BPC_CONTRACT_STATE.isCached = isCached;
    CRAFT_BPC_CONTRACT_STATE.refreshFailed = Boolean(payload?.refresh_failed);
    CRAFT_BPC_CONTRACT_STATE.lastFailureAt = String(payload?.last_failure_at || '').trim();
    CRAFT_BPC_CONTRACT_STATE.refreshQueued = Boolean(payload?.refresh_queued);
    CRAFT_BPC_CONTRACT_STATE.snapshotLoaded = true;
    let errorCount = 0;

    idsToFetch.forEach((blueprintTypeId) => {
        const rawOffers = contractMap[String(blueprintTypeId)];
        const normalizedOffers = Array.isArray(rawOffers)
            ? rawOffers
                .map((offer) => ({
                    blueprint_type_id: blueprintTypeId,
                    contract_id: Number(offer?.contract_id) || 0,
                    title: String(offer?.title || '').trim(),
                    price_total: Number(offer?.price_total) || 0,
                    price_per_run: Number(offer?.price_per_run) || 0,
                    runs: Math.max(1, Number(offer?.runs) || 1),
                    copies: Math.max(1, Number(offer?.copies) || 1),
                    me: Number(offer?.me) || 0,
                    te: Number(offer?.te) || 0,
                    issued_at: String(offer?.issued_at || ''),
                    expires_at: String(offer?.expires_at || ''),
                }))
                .filter((offer) => offer.contract_id > 0)
            : [];
        CRAFT_BPC_CONTRACT_STATE.offersByBlueprintType.set(blueprintTypeId, normalizedOffers);

        const fetchError = String(errorsMap[String(blueprintTypeId)] || '').trim();
        if (fetchError) {
            CRAFT_BPC_CONTRACT_STATE.fetchErrorsByBlueprintType.set(blueprintTypeId, fetchError);
            errorCount += 1;
            console.warn('[CraftBP] BPC contract fetch failed for blueprint', blueprintTypeId, fetchError);
        } else {
            CRAFT_BPC_CONTRACT_STATE.fetchErrorsByBlueprintType.delete(blueprintTypeId);
        }
    });
    return {
        errorCount,
        cacheTtlSeconds,
        cachedAt,
        expiresAt,
        fetchedAt,
        isCached,
        fetched: true,
    };
}

function getBuyBpcsSortKey() {
    const selectEl = document.getElementById('buyBpcsSortSelect');
    return String(selectEl ? selectEl.value : 'effective');
}

function sortBuyBpcOffers(offers, deficitRuns, sortKey) {
    const rows = Array.isArray(offers) ? [...offers] : [];
    const normalizedSortKey = String(sortKey || 'effective');
    rows.sort((left, right) => {
        const leftRuns = Math.max(1, Number(left.runs) || 1);
        const rightRuns = Math.max(1, Number(right.runs) || 1);
        const leftPrice = Math.max(0, Number(left.price_total) || 0);
        const rightPrice = Math.max(0, Number(right.price_total) || 0);
        const leftPricePerRun = Math.max(
            0,
            Number(left.price_per_run) || (leftPrice / leftRuns)
        );
        const rightPricePerRun = Math.max(
            0,
            Number(right.price_per_run) || (rightPrice / rightRuns)
        );
        const leftEffectiveRuns = Math.max(1, Math.min(leftRuns, Math.max(1, Number(deficitRuns) || 1)));
        const rightEffectiveRuns = Math.max(1, Math.min(rightRuns, Math.max(1, Number(deficitRuns) || 1)));
        const leftEffective = leftPrice / leftEffectiveRuns;
        const rightEffective = rightPrice / rightEffectiveRuns;

        if (normalizedSortKey === 'total_price' && leftPrice !== rightPrice) {
            return leftPrice - rightPrice;
        }
        if (
            (normalizedSortKey === 'effective' || normalizedSortKey === 'price_per_run')
            && leftPricePerRun !== rightPricePerRun
        ) {
            return leftPricePerRun - rightPricePerRun;
        }
        if (normalizedSortKey === 'runs_desc' && leftRuns !== rightRuns) {
            return rightRuns - leftRuns;
        }
        if (normalizedSortKey === 'me_desc' && Number(left.me) !== Number(right.me)) {
            return Number(right.me) - Number(left.me);
        }
        if (normalizedSortKey === 'te_desc' && Number(left.te) !== Number(right.te)) {
            return Number(right.te) - Number(left.te);
        }
        if (normalizedSortKey === 'newest') {
            const leftIssued = Date.parse(String(left.issued_at || '')) || 0;
            const rightIssued = Date.parse(String(right.issued_at || '')) || 0;
            if (leftIssued !== rightIssued) {
                return rightIssued - leftIssued;
            }
        }

        if (leftPricePerRun !== rightPricePerRun) {
            return leftPricePerRun - rightPricePerRun;
        }
        if (leftPrice !== rightPrice) {
            return leftPrice - rightPrice;
        }
        if (leftEffective !== rightEffective) {
            return leftEffective - rightEffective;
        }
        return leftRuns - rightRuns;
    });
    return rows;
}

function setBuyBpcsStatus(message, variant = 'info') {
    const statusEl = document.getElementById('buyBpcsStatus');
    if (!statusEl) {
        return;
    }
    if (!message) {
        statusEl.className = 'alert alert-info mb-3 d-none';
        statusEl.textContent = '';
        return;
    }
    statusEl.className = `alert alert-${variant} mb-3`;
    statusEl.textContent = String(message);
}

function formatBuyBpcsCacheCountdown(totalSeconds) {
    const safeSeconds = Math.max(0, Math.floor(Number(totalSeconds) || 0));
    const minutes = Math.floor(safeSeconds / 60);
    const seconds = safeSeconds % 60;
    return `${minutes}:${String(seconds).padStart(2, '0')}`;
}

function formatIsoDateTime(value) {
    const parsed = new Date(String(value || ''));
    if (Number.isNaN(parsed.getTime())) return String(value || '');
    return parsed.toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'short' });
}

function getBuyBpcsCacheRemainingSeconds() {
    const ttlSeconds = Math.max(0, Number(CRAFT_BPC_CONTRACT_STATE.cacheTtlSeconds) || 0);
    const lastFetchAtMs = Number(CRAFT_BPC_CONTRACT_STATE.lastFetchAtMs) || 0;
    if (ttlSeconds <= 0 || lastFetchAtMs <= 0) {
        return 0;
    }
    const elapsedSeconds = Math.max(0, Math.floor((Date.now() - lastFetchAtMs) / 1000));
    return Math.max(0, ttlSeconds - elapsedSeconds);
}

function renderBuyBpcsCacheTimer() {
    const timerEl = document.getElementById('buyBpcsCacheTimer');
    if (!timerEl) {
        return;
    }
    const ttlSeconds = Math.max(0, Number(CRAFT_BPC_CONTRACT_STATE.cacheTtlSeconds) || 0);
    const remainingSeconds = getBuyBpcsCacheRemainingSeconds();
    if (ttlSeconds <= 0 || Number(CRAFT_BPC_CONTRACT_STATE.lastFetchAtMs) <= 0) {
        timerEl.textContent = '';
        return;
    }
    if (remainingSeconds <= 0) {
        timerEl.textContent = __('Cache expired');
        return;
    }
    timerEl.textContent = `${__('Cache')}: ${formatBuyBpcsCacheCountdown(remainingSeconds)}`;
}

function ensureBuyBpcsCacheTimerTicker() {
    if (CRAFT_BPC_CONTRACT_STATE.cacheTimerHandle) {
        return;
    }
    CRAFT_BPC_CONTRACT_STATE.cacheTimerHandle = window.setInterval(() => {
        renderBuyBpcsCacheTimer();
    }, 1000);
}

function formatBuyBpcsAge(totalSeconds) {
    const safeSeconds = Math.max(0, Math.floor(Number(totalSeconds) || 0));
    if (safeSeconds < 60) {
        return __('less than a minute');
    }
    const hours = Math.floor(safeSeconds / 3600);
    const minutes = Math.floor((safeSeconds % 3600) / 60);
    return hours > 0 ? `${hours}h ${minutes}m` : `${minutes}m`;
}

function buyBpcsTimeTag(isoValue) {
    const value = String(isoValue || '');
    return `<time datetime="${escapeHtml(value)}" title="${escapeHtml(value)}">${escapeHtml(formatIsoDateTime(value))}</time>`;
}

// One of: 'none' (nothing loaded yet), 'failed' (the last refresh failed after
// the snapshot shown), 'current' (within the cache TTL) or 'cached' (older).
function getBuyBpcsSnapshotState() {
    if (!CRAFT_BPC_CONTRACT_STATE.snapshotLoaded || !CRAFT_BPC_CONTRACT_STATE.lastSynced) {
        return CRAFT_BPC_CONTRACT_STATE.refreshFailed ? 'failed' : 'none';
    }
    if (CRAFT_BPC_CONTRACT_STATE.refreshFailed) {
        return 'failed';
    }
    return CRAFT_BPC_CONTRACT_STATE.isCached ? 'current' : 'cached';
}

function renderBuyBpcsFreshness() {
    const el = document.getElementById('buyBpcsFreshness');
    if (!el) {
        return;
    }
    const state = getBuyBpcsSnapshotState();
    const lastSynced = CRAFT_BPC_CONTRACT_STATE.lastSynced;
    const ageSeconds = lastSynced ? Math.max(0, (Date.now() - (Date.parse(lastSynced) || Date.now())) / 1000) : 0;
    const labels = {
        none: [__('No contract snapshot loaded yet'), 'secondary'],
        current: [__('Current snapshot'), 'success'],
        cached: [__('Cached snapshot (older than the refresh interval)'), 'warning'],
        failed: [__('Last refresh failed'), 'danger'],
    };
    const [label, variant] = labels[state];
    const parts = [`<span class="badge text-bg-${variant}" data-bpc-snapshot-state="${state}">${escapeHtml(label)}</span>`];
    if (lastSynced) {
        parts.push(`${escapeHtml(__('Last ESI refresh'))}: ${buyBpcsTimeTag(lastSynced)}`);
        parts.push(`${escapeHtml(__('Local cache age'))}: ${escapeHtml(formatBuyBpcsAge(ageSeconds))}`);
    }
    if (state === 'failed' && CRAFT_BPC_CONTRACT_STATE.lastFailureAt) {
        parts.push(`${escapeHtml(__('Failed at'))}: ${buyBpcsTimeTag(CRAFT_BPC_CONTRACT_STATE.lastFailureAt)}${lastSynced ? ` - ${escapeHtml(__('showing the last successful snapshot'))}` : ''}`);
    }
    if (CRAFT_BPC_CONTRACT_STATE.refreshQueued) {
        parts.push(escapeHtml(__('A background refresh is queued')));
    }
    el.innerHTML = parts.join(' <span class="text-muted">&middot;</span> ');
    el.classList.toggle('d-none', false);
}

function recordBuyBpcsFetchTimestamp(cacheTtlSeconds = null, fetchedAtIso = '') {
    const parsedTtl = Number(cacheTtlSeconds);
    if (Number.isFinite(parsedTtl) && parsedTtl > 0) {
        CRAFT_BPC_CONTRACT_STATE.cacheTtlSeconds = Math.max(30, Math.floor(parsedTtl));
    }
    const parsedFetchedAt = Date.parse(String(fetchedAtIso || '').trim());
    if (Number.isFinite(parsedFetchedAt) && parsedFetchedAt > 0) {
        CRAFT_BPC_CONTRACT_STATE.lastFetchAtMs = parsedFetchedAt;
    }
    renderBuyBpcsCacheTimer();
}

function collectBuyBpcsRows() {
    const allRows = collectBlueprintCopyDeficits();
    const rowsByBlueprint = new Map();
    allRows.forEach((row) => {
        const blueprintTypeId = Number(row?.blueprintTypeId) || 0;
        if (!blueprintTypeId) {
            return;
        }
        rowsByBlueprint.set(blueprintTypeId, row);
    });

    const rows = [];
    allRows.forEach((row) => {
        if (Number(row?.deficitRuns) > 0) {
            rows.push(row);
        }
    });
    CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.forEach((offerMap, blueprintTypeIdRaw) => {
        const blueprintTypeId = Number(blueprintTypeIdRaw) || 0;
        if (!blueprintTypeId || !(offerMap instanceof Map) || offerMap.size === 0) {
            return;
        }
        const existing = rows.find((row) => Number(row?.blueprintTypeId) === blueprintTypeId);
        if (existing) {
            return;
        }
        const sourceRow = rowsByBlueprint.get(blueprintTypeId);
        if (sourceRow) {
            rows.push(sourceRow);
        }
    });

    rows.sort((left, right) => String(left.blueprintName).localeCompare(String(right.blueprintName), undefined, { sensitivity: 'base' }));
    return rows;
}

function renderBuyBpcsTab() {
    const listEl = document.getElementById('buyBpcsList');
    const emptyEl = document.getElementById('buyBpcsEmptyState');
    if (!listEl || !emptyEl) {
        return;
    }

    pruneSelectedContractsToCurrentProductionPlan();

    const rows = collectBuyBpcsRows();

    listEl.innerHTML = '';

    if (rows.length === 0) {
        emptyEl.classList.remove('d-none');
        return;
    }

    emptyEl.classList.add('d-none');
    const paneEl = document.getElementById('buy-bpcs-pane');
    const tabIsActive = Boolean(paneEl && paneEl.classList.contains('active'));
    if (tabIsActive && !CRAFT_BPC_CONTRACT_STATE.loading) {
        const missingOfferIds = rows
            .map((row) => Number(row.blueprintTypeId) || 0)
            .filter((blueprintTypeId) => {
                if (blueprintTypeId <= 0) {
                    return false;
                }
                if (CRAFT_BPC_CONTRACT_STATE.offersByBlueprintType.has(blueprintTypeId)) {
                    return false;
                }
                if (CRAFT_BPC_CONTRACT_STATE.fetchErrorsByBlueprintType.has(blueprintTypeId)) {
                    return false;
                }
                return true;
            });
        if (missingOfferIds.length > 0) {
            refreshBuyBpcsOffers({ force: false });
        }
    }
    const sortKey = getBuyBpcsSortKey();

    rows.forEach((row) => {
        const blueprintTypeId = Number(row.blueprintTypeId) || 0;
        const requiredRuns = Math.max(0, Number(row.required_runs ?? row.requiredRuns) || 0);
        const ownedRunsSelected = Math.max(0, Number(row.owned_runs_selected ?? row.ownedRuns) || 0);
        const contractRunsSelected = Math.max(0, Number(row.contract_runs_selected ?? row.selectedRuns) || 0);
        const remainingRuns = Math.max(0, Number(row.remaining_runs ?? row.deficitRuns) || 0);
        const selectedOffers = getSelectedContractOffersForBlueprint(blueprintTypeId);
        const selectedIds = new Set(selectedOffers.map((offer) => Number(offer.contract_id) || 0));
        const offers = CRAFT_BPC_CONTRACT_STATE.offersByBlueprintType.get(blueprintTypeId) || [];
        const mergedOffersById = new Map();
        offers.forEach((offer) => {
            const contractId = Number(offer?.contract_id) || 0;
            if (!contractId) {
                return;
            }
            mergedOffersById.set(contractId, offer);
        });
        selectedOffers.forEach((offer) => {
            const contractId = Number(offer?.contract_id) || 0;
            if (!contractId || mergedOffersById.has(contractId)) {
                return;
            }
            mergedOffersById.set(contractId, offer);
        });
        const sortedOffers = sortBuyBpcOffers(
            Array.from(mergedOffersById.values()),
            Math.max(1, remainingRuns || 1),
            sortKey
        );
        const isCoveredBySelectedContracts = remainingRuns <= 0 && selectedOffers.length > 0;
        const detailsId = `buy-bpc-offers-${blueprintTypeId}`;

        const card = document.createElement('section');
        card.className = 'card border-0 bg-body-tertiary';
        card.innerHTML = `
            <div class="card-body">
                <div class="d-flex flex-wrap justify-content-between align-items-start gap-2 mb-2">
                    <div>
                        <h6 class="mb-1">${escapeHtml(row.blueprintName)}</h6>
                        <div class="small text-muted">
                            ${escapeHtml(__('Required runs'))}: <strong>${formatInteger(requiredRuns)}</strong>
                            - ${escapeHtml(__('Owned runs'))}: <strong>${formatInteger(ownedRunsSelected)}</strong>
                            - ${escapeHtml(__('Contract runs'))}: <strong>${formatInteger(contractRunsSelected)}</strong>
                            - ${escapeHtml(__('Remaining'))}: <strong class="${remainingRuns > 0 ? 'text-danger' : 'text-success'}">${formatInteger(remainingRuns)}</strong>
                        </div>
                    </div>
                    ${isCoveredBySelectedContracts ? `
                    <button type="button" class="btn btn-outline-secondary btn-sm" data-bpc-coverage-toggle="${detailsId}">
                        ${escapeHtml(__('Show offers'))}
                    </button>
                    ` : ''}
                </div>
                ${isCoveredBySelectedContracts ? `
                <div class="alert alert-success py-2 px-3 small mb-2">
                    <i class="fas fa-check-circle me-1"></i>${escapeHtml(__('Covered by selected contracts. You can still expand and adjust.'))}
                </div>
                ` : ''}
                <div class="table-responsive ${isCoveredBySelectedContracts ? 'd-none' : ''}" data-bpc-offers-table="${detailsId}">
                    <table class="table table-sm align-middle mb-0">
                        <thead>
                            <tr>
                                <th>${escapeHtml(__('Contract'))}</th>
                                <th class="text-end">${escapeHtml(__('Price'))}</th>
                                <th class="text-end">${escapeHtml(__('Runs'))}</th>
                                <th class="text-end">ME</th>
                                <th class="text-end">TE</th>
                                <th class="text-end">${escapeHtml(__('ISK/run'))}</th>
                                <th class="text-end">${escapeHtml(__('Action'))}</th>
                            </tr>
                        </thead>
                        <tbody></tbody>
                    </table>
                </div>
            </div>
        `;

        if (isCoveredBySelectedContracts) {
            const toggleBtn = card.querySelector(`button[data-bpc-coverage-toggle="${detailsId}"]`);
            const tableWrap = card.querySelector(`div[data-bpc-offers-table="${detailsId}"]`);
            if (toggleBtn && tableWrap) {
                toggleBtn.addEventListener('click', () => {
                    const hidden = tableWrap.classList.contains('d-none');
                    tableWrap.classList.toggle('d-none', !hidden);
                    toggleBtn.textContent = hidden ? __('Hide offers') : __('Show offers');
                });
            }
        }

        const tbody = card.querySelector('tbody');
        if (!tbody) {
            listEl.appendChild(card);
            return;
        }

        if (sortedOffers.length === 0) {
            const tr = document.createElement('tr');
            tr.innerHTML = `
                <td colspan="7" class="text-muted small">
                    ${escapeHtml(__('No matching public Jita contracts found right now.'))}
                </td>
            `;
            tbody.appendChild(tr);
            listEl.appendChild(card);
            return;
        }

        sortedOffers.slice(0, 50).forEach((offer) => {
            const contractId = Number(offer.contract_id) || 0;
            const isSelected = selectedIds.has(contractId);
            const tr = document.createElement('tr');
            const offerExpiry = Date.parse(String(offer.expires_at || '')) || 0;
            const offerIssued = Date.parse(String(offer.issued_at || '')) || 0;
            const snapshotState = getBuyBpcsSnapshotState();
            const offerStatus = offerExpiry && offerExpiry <= Date.now()
                ? __('Expired')
                : (snapshotState === 'current' ? __('Current offer') : __('Cached offer'));
            tr.innerHTML = `
                <td class="small">
                    <strong>#${contractId}</strong>
                    ${offer.title ? `<span class="text-muted"> - ${escapeHtml(offer.title)}</span>` : ''}
                    <div class="text-muted">${escapeHtml(offerStatus)}${offerIssued ? ` · ${escapeHtml(__('listed'))} ${buyBpcsTimeTag(offer.issued_at)}` : ''}</div>
                    ${offer.expires_at ? `<div class="text-muted">${escapeHtml(__('expires'))}: <time datetime="${escapeHtml(offer.expires_at)}" title="${escapeHtml(offer.expires_at)}">${escapeHtml(formatIsoDateTime(offer.expires_at))}</time></div>` : ''}
                </td>
                <td class="text-end">${formatPrice(Number(offer.price_total) || 0)}</td>
                <td class="text-end">${formatInteger(Number(offer.runs) || 0)}</td>
                <td class="text-end">${formatInteger(Number(offer.me) || 0)}</td>
                <td class="text-end">${formatInteger(Number(offer.te) || 0)}</td>
                <td class="text-end">${formatPrice(Number(offer.price_per_run) || 0)}</td>
                <td class="text-end">
                    <button type="button" class="btn btn-sm ${isSelected ? 'btn-success' : 'btn-outline-primary'}" data-bpc-offer-toggle="1">
                        ${isSelected ? escapeHtml(__('Using')) : escapeHtml(__('Use this'))}
                    </button>
                </td>
            `;

            const button = tr.querySelector('button[data-bpc-offer-toggle="1"]');
            if (button) {
                button.addEventListener('click', () => {
                    let affectedBlueprintTypeIds = [];
                    if (isSelected) {
                        affectedBlueprintTypeIds = removeSelectedContractPack(contractId);
                    } else {
                        affectedBlueprintTypeIds = selectContractPackFromOffer(blueprintTypeId, offer);
                    }
                    if (affectedBlueprintTypeIds.length === 0) {
                        affectedBlueprintTypeIds = [blueprintTypeId];
                    }
                    Array.from(new Set(affectedBlueprintTypeIds)).forEach((affectedTypeId) => {
                        syncConfigureCardFromSelectedContracts(affectedTypeId);
                    });
                    saveSelectedBpcContractsToStorage();
                    refreshTabsAfterStateChange({ forceNeeded: true });
                });
            }

            tbody.appendChild(tr);
        });
        listEl.appendChild(card);
    });
}

async function refreshBuyBpcsOffers({ force = false } = {}) {
    const rows = collectBuyBpcsRows();
    const blueprintTypeIds = rows.map((row) => Number(row.blueprintTypeId) || 0).filter((id) => id > 0);
    if (blueprintTypeIds.length === 0) {
        setBuyBpcsStatus('', 'info');
        renderBuyBpcsTab();
        return;
    }

    CRAFT_BPC_CONTRACT_STATE.loading = true;
    setBuyBpcsStatus(__('Loading public Jita contracts...'), 'info');
    try {
        const fetchResult = await fetchBuyBpcOffersForBlueprints(blueprintTypeIds, { force });
        if (fetchResult?.fetched) {
            recordBuyBpcsFetchTimestamp(fetchResult.cacheTtlSeconds, fetchResult.cachedAt);
        }
        if (revalidateSelectedBpcContracts().length > 0) {
            refreshTabsAfterStateChange({ forceNeeded: true });
        }
        const fetchErrorCount = Number(fetchResult?.errorCount) || 0;
        const existingErrorCount = blueprintTypeIds.filter(
            (blueprintTypeId) => CRAFT_BPC_CONTRACT_STATE.fetchErrorsByBlueprintType.has(blueprintTypeId)
        ).length;
        const droppedSelections = CRAFT_BPC_CONTRACT_STATE.droppedSelections || [];
        if (droppedSelections.length > 0) {
            setBuyBpcsStatus(
                `${__('Removed selected contracts that expired or are no longer listed')}: ${droppedSelections.map((id) => `#${id}`).join(', ')}`,
                'warning'
            );
        } else if ((fetchErrorCount + existingErrorCount) > 0) {
            setBuyBpcsStatus(
                __('Some blueprint contract lookups failed. Check server logs for craft_bpc_contracts/public_contracts details.'),
                'warning'
            );
        } else {
            if (fetchResult?.fetched && fetchResult?.isCached && !force) {
                setBuyBpcsStatus(__('Loaded from local snapshot cache (not real-time).'), 'info');
            } else {
                setBuyBpcsStatus('', 'info');
            }
        }
    } catch (error) {
        console.error('[CraftBP] Failed loading BPC contract offers', error);
        blueprintTypeIds.forEach((blueprintTypeId) => {
            if (!CRAFT_BPC_CONTRACT_STATE.offersByBlueprintType.has(blueprintTypeId)) {
                CRAFT_BPC_CONTRACT_STATE.fetchErrorsByBlueprintType.set(
                    blueprintTypeId,
                    String(error?.message || 'request_failed').slice(0, 220)
                );
            }
        });
        setBuyBpcsStatus(__('Unable to load public Jita contracts right now.'), 'warning');
    } finally {
        CRAFT_BPC_CONTRACT_STATE.loading = false;
        renderBuyBpcsFreshness();
        renderBuyBpcsTab();
    }
}

function initializeBuyBpcsTab() {
    if (CRAFT_BPC_CONTRACT_STATE.loaded) {
        return;
    }
    CRAFT_BPC_CONTRACT_STATE.loaded = true;
    ensureBuyBpcsCacheTimerTicker();
    renderBuyBpcsCacheTimer();

    const sortSelect = document.getElementById('buyBpcsSortSelect');
    if (sortSelect) {
        sortSelect.addEventListener('change', () => {
            renderBuyBpcsTab();
        });
    }

    const refreshBtn = document.getElementById('buyBpcsRefreshBtn');
    if (refreshBtn) {
        refreshBtn.addEventListener('click', () => {
            refreshBuyBpcsOffers({ force: true });
        });
    }

    const tabButton = document.getElementById('buy-bpcs-tab-btn');
    if (tabButton) {
        tabButton.addEventListener('shown.bs.tab', () => {
            refreshBuyBpcsOffers({ force: false });
        });
    }

    CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.forEach((_offerMap, blueprintTypeId) => {
        syncConfigureCardFromSelectedContracts(blueprintTypeId);
    });

    renderConfigureBoughtBpcsSection();
    renderBuyBpcsTab();
    renderBuyBpcsFreshness();

    // Restored selections are revalidated on load, not only when the tab is
    // opened. Expired ones are dropped synchronously, before the rest of page
    // init computes coverage; the live snapshot check follows asynchronously
    // and refreshes the tabs itself if it drops anything.
    if (CRAFT_BPC_CONTRACT_STATE.selectedByBlueprintType.size > 0) {
        revalidateSelectedBpcContracts();
        refreshBuyBpcsOffers({ force: false });
    }
}

function syncFinalProductRowsInFinancialTab(tableBody, pricesMap = null) {
    if (!tableBody) return;

    const products = typeof getBasketProducts === 'function' ? getBasketProducts() : [];
    const normalizedProducts = [];
    if (products.length > 0) {
        products.forEach(p => {
            const bpId = Number(p.blueprint_type_id || p.type_id || 0);
            const prodTypeId = Number(p.product_type_id || 0) || bpId;
            const runs = Math.max(1, Number(p.runs) || 1);
            const outputQty = Math.max(1, Number(p.output_qty || p.final_product_qty) || runs);
            let name = String(p.product_name || p.blueprint_name || `Product #${prodTypeId}`).trim();
            name = name.replace(/\s+Blueprint$/i, '').replace(/\s+Reaction Formula$/i, '');
            const iconUrl = p.product_icon_url || (prodTypeId ? `https://images.evetech.net/types/${prodTypeId}/icon?size=32` : (p.blueprint_icon_url || `https://images.evetech.net/types/${bpId}/bp?size=32`));
            normalizedProducts.push({
                blueprint_type_id: bpId,
                product_type_id: prodTypeId,
                runs,
                output_qty: outputQty,
                name,
                icon_url: iconUrl,
            });
        });
    } else {
        const rootBpId = Number(window.BLUEPRINT_DATA?.bp_type_id || window.BLUEPRINT_DATA?.type_id || 0);
        const rootProdId = Number(window.BLUEPRINT_DATA?.product_type_id || CRAFT_BP.productTypeId || rootBpId);
        const rootRuns = Math.max(1, Number(window.BLUEPRINT_DATA?.num_runs || 1));
        const rootOutput = Math.max(1, Number(window.BLUEPRINT_DATA?.final_product_qty || rootRuns));
        let rootName = String(window.BLUEPRINT_DATA?.product_name || window.BLUEPRINT_DATA?.bp_name || window.BLUEPRINT_DATA?.name || 'Product').trim();
        rootName = rootName.replace(/\s+Blueprint$/i, '').replace(/\s+Reaction Formula$/i, '');
        normalizedProducts.push({
            blueprint_type_id: rootBpId,
            product_type_id: rootProdId,
            runs: rootRuns,
            output_qty: rootOutput,
            name: rootName,
            icon_url: `https://images.evetech.net/types/${rootProdId}/icon?size=32`,
        });
    }

    const existingFinalRows = new Map();
    tableBody.querySelectorAll('tr.final-product-row, tr#finalProductRow, tr[data-row-kind="final_product"]').forEach(r => {
        const tid = Number(r.getAttribute('data-type-id') || 0);
        if (tid > 0) {
            existingFinalRows.set(tid, r);
        }
    });

    const activeTypeIds = new Set();
    const missingPriceTypeIds = [];

    normalizedProducts.forEach((prod) => {
        const prodTypeId = prod.product_type_id;
        activeTypeIds.add(prodTypeId);
        let row = existingFinalRows.get(prodTypeId);

        const currentQty = prod.output_qty;
        const runsLabel = `${formatInteger(prod.runs)} ${prod.runs === 1 ? __('run') : __('runs')}`;

        let initialSalePrice = 0;
        let initialFuzzPrice = 0;
        if (pricesMap && typeof pricesMap.get === 'function') {
            const p = pricesMap.get(prodTypeId);
            if (p) {
                initialSalePrice = p.sale ?? p.real ?? 0;
                initialFuzzPrice = p.fuzzwork ?? p.fuzzPrice ?? 0;
            }
        }
        if (window.SimulationAPI && typeof window.SimulationAPI.getPrice === 'function') {
            const s = window.SimulationAPI.getPrice(prodTypeId, 'sale');
            if (s && typeof s.value === 'number') initialSalePrice = s.value;
            const f = window.SimulationAPI.getPrice(prodTypeId, 'fuzzwork');
            if (f && typeof f.value === 'number') initialFuzzPrice = f.value;
        }

        if (row) {
            row.className = 'table-success fw-semibold final-product-row';
            row.setAttribute('data-type-id', String(prodTypeId));
            row.setAttribute('data-runs', String(prod.runs));
            row.setAttribute('data-row-kind', 'final_product');
            const img = row.querySelector('.eve-type-icon, .item-icon-cell img');
            if (img) {
                img.src = prod.icon_url;
                img.alt = prod.name;
            }
            const nameSpan = row.querySelector('.craft-planner-item-name, .item-name-cell .fw-semibold');
            if (nameSpan) {
                nameSpan.textContent = prod.name;
            }
            const runBadge = row.querySelector('.final-product-run-badge, #finalProductRunBadge');
            if (runBadge) {
                runBadge.textContent = runsLabel;
            }
            const qtyCell = row.querySelector('.craft-financial-qty-cell, [data-qty]');
            if (qtyCell) {
                qtyCell.setAttribute('data-qty', String(currentQty));
                const badge = qtyCell.querySelector('.badge');
                if (badge) {
                    badge.textContent = formatInteger(currentQty);
                } else {
                    qtyCell.textContent = formatInteger(currentQty);
                }
            }
            const saleInput = row.querySelector('.sale-price-unit');
            if (saleInput) {
                saleInput.setAttribute('data-type-id', String(prodTypeId));
            }
            const fuzzInput = row.querySelector('.fuzzwork-price');
            if (fuzzInput) {
                fuzzInput.setAttribute('data-type-id', String(prodTypeId));
            }
            tableBody.appendChild(row);
        } else {
            const tr = document.createElement('tr');
            tr.className = 'table-success fw-semibold final-product-row';
            tr.setAttribute('data-type-id', String(prodTypeId));
            tr.setAttribute('data-runs', String(prod.runs));
            tr.setAttribute('data-row-kind', 'final_product');

            tr.innerHTML = `
                <td data-manual-label="${escapeHtml(__('Manual'))}">
                    <div class="d-flex align-items-center gap-2 craft-planner-item-flex">
                        <img src="${prod.icon_url}"
                            alt="${escapeHtml(prod.name)}"
                            class="rounded eve-type-icon eve-type-icon--28"
                            onerror="this.style.display='none';">
                        <span class="craft-planner-item-name-wrap">
                            <span class="text-xs fw-bold craft-planner-item-name">${escapeHtml(prod.name)}</span>
                            <span class="badge bg-primary-subtle text-primary-emphasis ms-2 final-product-run-badge">${escapeHtml(runsLabel)}</span>
                        </span>
                    </div>
                </td>
                <td class="text-end text-xs craft-financial-qty-cell" data-qty="${currentQty}">
                    <span class="badge bg-success text-white">${formatInteger(currentQty)}</span>
                </td>
                <td class="text-end">
                    <input type="text"
                            inputmode="decimal"
                            class="form-control form-control-sm fuzzwork-price text-end bg-light text-xs"
                            data-type-id="${prodTypeId}"
                            value="${formatCraftPriceInputValue(initialFuzzPrice)}"
                            readonly>
                </td>
                <td class="text-end">
                    <input type="text"
                            inputmode="decimal"
                            class="form-control form-control-sm sale-price-unit text-end text-xs"
                            data-type-id="${prodTypeId}"
                            value="${formatCraftPriceInputValue(initialSalePrice || initialFuzzPrice)}">
                </td>
                <td class="text-end text-xs total-revenue fw-semibold">0</td>
                <td class="text-center text-xs text-muted"
                    title="${escapeHtml(__('Overall margin is shown in the summary above and in the Net Profit row below.'))}">—</td>
            `;

            const saleInput = tr.querySelector('.sale-price-unit');
            const fuzzInput = tr.querySelector('.fuzzwork-price');
            attachPriceInputListener(saleInput);
            bindCraftPriceInputFormatting(saleInput);
            bindCraftPriceInputFormatting(fuzzInput);

            tableBody.appendChild(tr);

            if (initialFuzzPrice <= 0) {
                missingPriceTypeIds.push(String(prodTypeId));
            }
        }
    });

    existingFinalRows.forEach((row, typeId) => {
        if (!activeTypeIds.has(typeId)) {
            row.remove();
        }
    });

    if (missingPriceTypeIds.length > 0 && typeof fetchAllPrices === 'function') {
        fetchAllPrices(missingPriceTypeIds).then(prices => {
            const inputs = Array.from(tableBody.querySelectorAll('input.sale-price-unit, input.fuzzwork-price'))
                .filter(inp => missingPriceTypeIds.includes(inp.getAttribute('data-type-id')));
            if (typeof populatePrices === 'function') {
                populatePrices(inputs, prices);
            }
            if (typeof recalcFinancials === 'function') {
                recalcFinancials();
            }
        });
    }
}

function updateFinancialTabFromState() {
    const tableBody = document.getElementById('financialItemsBody');
    if (!tableBody || !window.SimulationAPI || typeof window.SimulationAPI.getFinancialItems !== 'function') {
        return;
    }

    const finalizeFinancialRefresh = () => {
        if (typeof recalcFinancials === 'function') {
            recalcFinancials();
        }
        if (typeof scheduleImportFeesRecalculation === 'function') {
            scheduleImportFeesRecalculation({ syncActual: false });
        }
        if (typeof decorateNeededRowsWithBuyback === 'function') {
            decorateNeededRowsWithBuyback(CRAFT_COMPUTED_NEEDED_ROWS || []);
        }
    };

    syncManualFinancialStateFromDom();

    const finalRow = document.getElementById('finalProductRow');
    const shippingRow = document.getElementById('shippingCostRow');
    const insertAnchor = shippingRow || finalRow || null;
    const productTypeId = getProductTypeIdValue();
    const pricesMap = getSimulationPricesMap();

    const allBasketProducts = typeof getBasketProducts === 'function' ? getBasketProducts() : [];
    const allBasketProductTypeIds = new Set();
    allBasketProducts.forEach(p => {
        const tid = Number(p.product_type_id || p.type_id || 0);
        if (tid > 0) allBasketProductTypeIds.add(tid);
    });
    if (productTypeId) {
        allBasketProductTypeIds.add(productTypeId);
    }

    const aggregated = new Map();
    const items = window.SimulationAPI.getFinancialItems() || [];

    items.forEach(item => {
        const typeId = Number(item.typeId ?? item.type_id);
        if (!typeId || allBasketProductTypeIds.has(typeId) || CRAFT_MANUAL_FINANCIAL_STATE.excludedTypeIds.has(typeId)) {
            return;
        }
        const quantity = Math.max(0, Math.ceil(Number(item.quantity ?? item.qty ?? 0)) || 0);
        const requiredQuantity = Math.max(
            0,
            Math.ceil(Number(item.requiredQuantity ?? item.quantity ?? item.qty ?? 0)) || 0
        );
        // Gate on required, not payable: a row fully covered by owned stock nets
        // to zero but must stay visible so its "Owned: N / Need: N" note shows.
        if (requiredQuantity <= 0) {
            return;
        }
        const existing = aggregated.get(typeId) || {
            typeId,
            typeName: item.typeName || item.type_name || '',
            quantity: 0,
            requiredQuantity: 0,
            ownedQuantity: 0,
            marketGroup: item.marketGroup || item.market_group || '',
            rowKind: 'material',
            rowKey: `material:${typeId}`,
        };
        existing.quantity += quantity;
        existing.requiredQuantity += requiredQuantity;
        existing.ownedQuantity += Math.max(0, Math.ceil(Number(item.ownedQuantity) || 0));
        if (!existing.marketGroup && (item.marketGroup || item.market_group)) {
            existing.marketGroup = item.marketGroup || item.market_group || '';
        }
        aggregated.set(typeId, existing);
    });

    getManualFinancialStateItems().forEach((item) => {
        const typeId = Number(item.typeId ?? item.type_id) || 0;
        if (!typeId) {
            return;
        }

        const quantity = Math.max(0, Math.ceil(Number(item.quantity ?? item.qty ?? 0) || 0));
        if (quantity <= 0) {
            return;
        }

        aggregated.set(typeId, {
            typeId,
            typeName: item.typeName || item.type_name || item.name || '',
            quantity,
            marketGroup: item.marketGroup || item.market_group || '',
            rowKind: 'material',
            rowKey: String(item.rowKey || `manual-material:${typeId}`),
            isManualFinancial: true,
            realPrice: Number(item.realPrice) || 0,
            fuzzworkPrice: Number(item.fuzzworkPrice ?? item.fuzzPrice) || 0,
        });
    });

    const ordering = getDashboardMaterialsOrdering();
    const sortedMaterials = Array.from(aggregated.values()).sort((a, b) => {
        const typeA = Number(a.typeId) || 0;
        const typeB = Number(b.typeId) || 0;

        const dashboardA = ordering.itemOrder.get(typeA);
        const dashboardB = ordering.itemOrder.get(typeB);
        const groupA = (a.marketGroup || ordering.fallbackGroupName);
        const groupB = (b.marketGroup || ordering.fallbackGroupName);

        const groupIdxA = dashboardA ? dashboardA.groupIdx : (ordering.groupOrder.has(groupA) ? ordering.groupOrder.get(groupA) : Number.POSITIVE_INFINITY);
        const groupIdxB = dashboardB ? dashboardB.groupIdx : (ordering.groupOrder.has(groupB) ? ordering.groupOrder.get(groupB) : Number.POSITIVE_INFINITY);
        if (groupIdxA !== groupIdxB) {
            return groupIdxA - groupIdxB;
        }

        // If both are in the dashboard materials list, keep the exact dashboard item order.
        const itemIdxA = dashboardA ? dashboardA.itemIdx : Number.POSITIVE_INFINITY;
        const itemIdxB = dashboardB ? dashboardB.itemIdx : Number.POSITIVE_INFINITY;
        if (itemIdxA !== itemIdxB) {
            return itemIdxA - itemIdxB;
        }

        // Fallbacks (for craftables not present on the dashboard materials list)
        const groupCmp = String(groupA).localeCompare(String(groupB), undefined, { sensitivity: 'base' });
        if (groupCmp !== 0) {
            return groupCmp;
        }
        return String(a.typeName).localeCompare(String(b.typeName), undefined, { sensitivity: 'base' });
    });

    // Tree-derived rows already carry their owned coverage from the shared
    // allocation engine. Manual rows (e.g. compressed ore swapped in for
    // minerals) are not part of the production tree, so they get a residual
    // pass over whatever stock the engine did not spend. Copies are used so
    // repeated renders stay idempotent.
    const ownedAllocation = getOwnedAllocation();
    const residualOwnedByType = new Map(
        ownedAllocation ? ownedAllocation.remainingOwnedByType : []
    );
    const residualOwnedByName = new Map(
        ownedAllocation ? ownedAllocation.remainingOwnedByName : []
    );

    const materialsWithOwnedCoverage = sortedMaterials.map((item) => {
        const typeId = Number(item.typeId || item.type_id) || 0;
        const requiredQty = Math.max(
            0,
            Math.ceil(Number(item.requiredQuantity ?? item.quantity ?? item.qty ?? 0) || 0)
        );

        if (!item.isManualFinancial) {
            const ownedQty = Math.min(
                requiredQty,
                Math.max(0, Math.ceil(Number(item.ownedQuantity) || 0))
            );
            return {
                ...item,
                requiredQuantity: requiredQty,
                ownedQuantity: ownedQty,
                quantity: Math.max(0, requiredQty - ownedQty),
            };
        }

        let ownedQty = 0;
        const availableOwned = Math.max(0, Number(residualOwnedByType.get(typeId) || 0));
        const coveredByType = Math.min(requiredQty, availableOwned);
        if (coveredByType > 0) {
            residualOwnedByType.set(typeId, availableOwned - coveredByType);
            ownedQty += coveredByType;
        }

        const remainingRequiredAfterType = Math.max(0, requiredQty - ownedQty);
        if (remainingRequiredAfterType > 0) {
            const normalizedTypeName = normalizeOwnedMaterialName(
                item.typeName || item.type_name || item.name || ''
            );
            if (normalizedTypeName) {
                const availableByName = Math.max(0, Number(residualOwnedByName.get(normalizedTypeName) || 0));
                const coveredByName = Math.min(remainingRequiredAfterType, availableByName);
                if (coveredByName > 0) {
                    residualOwnedByName.set(normalizedTypeName, availableByName - coveredByName);
                    ownedQty += coveredByName;
                }
            }
        }

        return {
            ...item,
            requiredQuantity: requiredQty,
            ownedQuantity: ownedQty,
            quantity: Math.max(0, requiredQty - ownedQty),
        };
    });

    if (ownedAllocation) {
        // Published for the Shopping List and its "Copy Leftovers" export.
        ownedAllocation.leftoverOwnedByType = residualOwnedByType;
        ownedAllocation.leftoverOwnedByName = residualOwnedByName;
    }

    const selectedBpcRows = collectSelectedBlueprintContractRows().map((row) => ({
        ...row,
        requiredQuantity: Math.max(0, Math.ceil(Number(row.quantity) || 0)),
        ownedQuantity: 0,
    }));
    const sortedItems = [...selectedBpcRows, ...materialsWithOwnedCoverage];

    const existingRows = new Map();
    tableBody.querySelectorAll('tr[data-type-id]').forEach(row => {
        if (finalRow && row === finalRow) {
            return;
        }
        if (row.classList.contains('final-product-row') || row.getAttribute('data-row-kind') === 'final_product') {
            return;
        }
        const typeId = Number(row.getAttribute('data-type-id')) || 0;
        if (!typeId) {
            return;
        }
        const explicitKey = String(row.getAttribute('data-row-key') || '').trim();
        const rowKind = String(row.getAttribute('data-row-kind') || 'material').toLowerCase() === 'bpc' ? 'bpc' : 'material';
        const rowKey = explicitKey || `${rowKind}:${typeId}`;
        existingRows.set(rowKey, row);
    });

    const newRows = [];

    sortedItems.forEach(item => {
        const rowKey = getFinancialRowKey(item);
        if (!rowKey) {
            return;
        }
        let row = existingRows.get(rowKey);
        if (row) {
            updateFinancialRow(row, item);
            tableBody.insertBefore(row, insertAnchor);
            existingRows.delete(rowKey);
        } else {
            const buildResult = buildFinancialRow(item, pricesMap);
            row = buildResult.row;
            tableBody.insertBefore(row, insertAnchor);
            newRows.push(buildResult);
        }
    });

    existingRows.forEach(row => row.remove());

    syncFinalProductRowsInFinancialTab(tableBody, pricesMap);

    if (newRows.length > 0) {
        const pricedRows = newRows.filter((entry) => !entry.isBpc && !entry.isManualFinancial);
        newRows
            .filter((entry) => entry.isBpc)
            .forEach(({ typeId, fuzzInput }) => {
                if (fuzzInput) {
                    fuzzInput.value = '0.00';
                    fuzzInput.classList.remove('bg-warning', 'border-warning');
                    fuzzInput.removeAttribute('title');
                }
                if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function') {
                    window.SimulationAPI.setPrice(typeId, 'fuzzwork', 0);
                }
            });

        const typeIds = Array.from(new Set(
            pricedRows
                .map(entry => Number(entry.typeId) || 0)
                .filter((typeId) => typeId > 0)
                .map((typeId) => String(typeId))
        ));
        if (typeIds.length === 0) {
            finalizeFinancialRefresh();
            return;
        }
        fetchAllPrices(typeIds).then(prices => {
            pricedRows.forEach(({ typeId, fuzzInput, realInput }) => {
                const priceValue = parseFloat(prices[typeId] ?? prices[String(typeId)]) || 0;
                setCraftPriceInputValue(fuzzInput, priceValue);
                if (priceValue <= 0) {
                    fuzzInput.classList.add('bg-warning', 'border-warning');
                    fuzzInput.setAttribute('title', __('Price not available (Fuzzwork)'));
                } else {
                    fuzzInput.classList.remove('bg-warning', 'border-warning');
                    fuzzInput.removeAttribute('title');
                }
                if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function') {
                    window.SimulationAPI.setPrice(typeId, 'fuzzwork', priceValue);
                }
                // Real Price stays at 0 by default; do not copy Fuzzwork
            });
            finalizeFinancialRefresh();
        });
    } else {
        finalizeFinancialRefresh();
    }
}

function getCraftFinalProductLabel() {
    const payload = window.BLUEPRINT_DATA || {};
    let label = String(
        payload.product_name
        || payload.productName
        || payload.bp_name
        || payload.name
        || payload.type_name
        || payload.typeName
        || ''
    ).trim();
    if (label) {
        label = label.replace(/\s+Blueprint$/i, '').replace(/\s+Reaction Formula$/i, '');
        return label;
    }

    const buildTabLabel = document.querySelector('#build-pane .table-primary .small.fw-bold');
    if (buildTabLabel && buildTabLabel.textContent) {
        const text = String(buildTabLabel.textContent).trim();
        if (text) {
            return text.replace(/\s+Blueprint$/i, '').replace(/\s+Reaction Formula$/i, '');
        }
    }

    return __('Final product');
}

function syncCraftFinalProductLabel() {
    const finalRow = document.getElementById('finalProductRow');
    if (!finalRow) {
        return;
    }

    const labelEl = finalRow.querySelector('.craft-planner-item-name');
    if (labelEl) {
        labelEl.textContent = getCraftFinalProductLabel();
    }

    const runBadgeEl = document.getElementById('finalProductRunBadge') || finalRow.querySelector('.final-product-run-badge');
    if (runBadgeEl) {
        const payload = window.BLUEPRINT_DATA || {};
        const runCount = Math.max(0, Math.ceil(Number(payload.num_runs || payload.numRuns || 0) || 0));
        runBadgeEl.textContent = runCount > 0
            ? `${formatInteger(runCount)} ${runCount === 1 ? __('run') : __('runs')}`
            : __('No runs');
    }
}

function getTreeSwitchModeForType(typeId) {
    const numericTypeId = Number(typeId) || 0;
    if (!numericTypeId) {
        return 'prod';
    }

    const switchEls = Array.from(
        document.querySelectorAll(`#tab-tree input.mat-switch[data-type-id="${numericTypeId}"]`)
    );
    if (switchEls.length > 0) {
        const usableSwitches = switchEls.filter(
            (switchEl) => switchEl.dataset.fixedMode !== 'useless' && switchEl.dataset.userState !== 'useless'
        );
        if (usableSwitches.length === 0) {
            return 'useless';
        }

        const unlockedSwitches = usableSwitches.filter(
            (switchEl) => !(switchEl.dataset.lockedByParent === 'true' && switchEl.disabled)
        );
        if (unlockedSwitches.length > 0) {
            return unlockedSwitches.some((switchEl) => Boolean(switchEl.checked)) ? 'prod' : 'buy';
        }

        // Every visible switch for this type is parent-locked, so treat it as BUY.
        return 'buy';
    }

    if (window.SimulationAPI && typeof window.SimulationAPI.getSwitchState === 'function') {
        const stateFromApi = window.SimulationAPI.getSwitchState(numericTypeId);
        if (stateFromApi === 'buy' || stateFromApi === 'prod' || stateFromApi === 'useless') {
            return stateFromApi;
        }
    }
    return 'prod';
}

function buildMaterialUsageTargetsByType() {
    const usageByType = new Map();
    const tree = window.BLUEPRINT_DATA && Array.isArray(window.BLUEPRINT_DATA.materials_tree)
        ? window.BLUEPRINT_DATA.materials_tree
        : [];
    if (tree.length === 0) {
        return usageByType;
    }

    const finalProductLabel = getCraftFinalProductLabel();

    const addUsage = (typeId, targetName) => {
        const numericTypeId = Number(typeId) || 0;
        if (!numericTypeId) {
            return;
        }
        const normalizedTarget = String(targetName || '').trim() || finalProductLabel;
        if (!usageByType.has(numericTypeId)) {
            usageByType.set(numericTypeId, new Set());
        }
        usageByType.get(numericTypeId).add(normalizedTarget);
    };

    const walk = (nodes, currentTargetName) => {
        (Array.isArray(nodes) ? nodes : []).forEach((node) => {
            const typeId = Number(node?.type_id || node?.typeId) || 0;
            if (!typeId) {
                return;
            }

            const qty = Math.max(0, Math.ceil(Number(node?.quantity ?? node?.qty ?? 0))) || 0;
            if (!qty) {
                return;
            }

            const typeName = String(node?.type_name || node?.typeName || '').trim();
            const children = Array.isArray(node?.sub_materials)
                ? node.sub_materials
                : (Array.isArray(node?.subMaterials) ? node.subMaterials : []);
            const craftable = children.length > 0;
            const currentTarget = currentTargetName || finalProductLabel;

            if (!craftable) {
                addUsage(typeId, currentTarget);
                return;
            }

            const mode = getTreeSwitchModeForType(typeId);
            if (mode === 'useless') {
                return;
            }
            if (mode === 'buy') {
                addUsage(typeId, currentTarget);
                return;
            }

            const nextTarget = typeName || currentTarget;
            walk(children, nextTarget);
        });
    };

    walk(tree, finalProductLabel);
    return usageByType;
}

function formatUsageSummaryText(targetNamesSet) {
    const targetNames = Array.from(targetNamesSet || [])
        .map((name) => String(name || '').trim())
        .filter(Boolean)
        .sort((left, right) => left.localeCompare(right, undefined, { sensitivity: 'base' }));

    if (targetNames.length === 0) {
        return __('Used in current production chain');
    }

    const visibleTargets = targetNames.slice(0, 3);
    const baseText = `${__('Used to make')}: ${visibleTargets.join(', ')}`;
    if (targetNames.length <= visibleTargets.length) {
        return baseText;
    }

    const remainder = targetNames.length - visibleTargets.length;
    return `${baseText} (+${remainder} ${__('more')})`;
}

function updateMaterialsTabFromState() {
    const container = document.getElementById('materialsGroupsContainer');
    if (!container || !window.SimulationAPI || typeof window.SimulationAPI.getFinancialItems !== 'function') {
        return;
    }

    const emptyState = document.getElementById('materialsEmptyState');
    const productTypeId = getProductTypeIdValue();
    const fallbackGroupName = __('Other');
    const aggregated = new Map();
    const usageByType = buildMaterialUsageTargetsByType();
    const treeScopedItems = buildNeededItemsFromAllocation(getOwnedAllocation());
    const items = Array.isArray(CRAFT_COMPUTED_NEEDED_ROWS)
        ? CRAFT_COMPUTED_NEEDED_ROWS
        : (Array.isArray(treeScopedItems) && treeScopedItems.length > 0
            ? treeScopedItems
            : (window.SimulationAPI.getFinancialItems() || []));

    items.forEach(item => {
        const typeId = Number(item.typeId ?? item.type_id);
        if (!typeId || (productTypeId && typeId === productTypeId)) {
            return;
        }
        const quantity = Math.ceil(Number(item.quantity ?? item.qty ?? 0));
        if (quantity <= 0) {
            return;
        }
        const existing = aggregated.get(typeId) || {
            typeId,
            typeName: item.typeName || item.type_name || item.name || '',
            quantity: 0,
            marketGroup: item.marketGroup || item.market_group || ''
        };
        existing.quantity += quantity;
        if (!existing.marketGroup && (item.marketGroup || item.market_group)) {
            existing.marketGroup = item.marketGroup || item.market_group || '';
        }
        aggregated.set(typeId, existing);
    });

    const groups = new Map();
    aggregated.forEach(entry => {
        const groupName = entry.marketGroup ? entry.marketGroup : fallbackGroupName;
        if (!groups.has(groupName)) {
            groups.set(groupName, []);
        }
        groups.get(groupName).push(entry);
    });

    if (groups.size === 0) {
        container.innerHTML = '';
        const emptyCountEl = document.getElementById('totalMaterialsCount');
        if (emptyCountEl) {
            emptyCountEl.textContent = '-';
        }
        if (emptyState) {
            emptyState.style.display = '';
        }
        return;
    }

    const sortedGroups = Array.from(groups.entries()).sort((a, b) => a[0].localeCompare(b[0], undefined, { sensitivity: 'base' }));
    container.innerHTML = '';

    sortedGroups.forEach(([groupName, groupItems]) => {
        groupItems.sort((a, b) => a.typeName.localeCompare(b.typeName, undefined, { sensitivity: 'base' }));

        const rowsHtml = groupItems.map(item => `
            <tr data-type-id="${item.typeId}">
                <td class="fw-semibold">
                    <div class="d-flex align-items-center gap-3">
                        <img src="https://images.evetech.net/types/${item.typeId}/icon?size=32" alt="${escapeHtml(item.typeName)}" class="rounded" style="width:30px;height:30px;background:#f3f4f6;" onerror="this.style.display='none';">
                        <span class="badge bg-info-subtle text-info-emphasis px-2 py-1">${escapeHtml(item.typeName)}</span>
                    </div>
                </td>
                <td class="text-end">
                    <span class="badge bg-primary text-white" data-qty="${item.quantity}">${formatInteger(item.quantity)}</span>
                </td>
                <td class="small text-muted">${escapeHtml(formatUsageSummaryText(usageByType.get(Number(item.typeId) || 0) || new Set()))}</td>
            </tr>
        `).join('');

        // Root carries .craft-group-card and the body carries .craft-group-items
        // so the Expand/Collapse all controls and their CSS actually apply to
        // the cards this function renders.
        const countLabel = __('Distinct material types in this category');
        const card = document.createElement('div');
        card.className = 'craft-group-card card shadow-sm mb-4';
        card.innerHTML = `
            <div class="card-header craft-group-header d-flex align-items-center justify-content-between bg-body-secondary" role="button" tabindex="0" aria-expanded="true">
                <div class="me-2 fw-semibold">
                    <i class="fas fa-layer-group text-primary me-2" aria-hidden="true"></i>${escapeHtml(groupName)}
                </div>
                <div class="d-flex align-items-center gap-2">
                    <span class="badge bg-primary-subtle text-primary fw-semibold" title="${escapeHtml(countLabel)}" aria-label="${escapeHtml(`${groupItems.length} — ${countLabel}`)}">${groupItems.length}</span>
                    <i class="fas fa-chevron-down craft-group-toggle text-muted" aria-hidden="true"></i>
                </div>
            </div>
            <div class="craft-group-items card-body p-0">
                <div class="table-responsive">
                    <table class="table table-hover table-sm align-middle mb-0">
                        <thead class="table-light">
                            <tr>
                                <th>${__('Material')}</th>
                                <th class="text-end">${__('Quantity')}</th>
                                <th>${__('Needed for')}</th>
                            </tr>
                        </thead>
                        <tbody>${rowsHtml}</tbody>
                    </table>
                </div>
            </div>
        `;
        const header = card.querySelector('.craft-group-header');
        const toggleGroup = () => {
            const collapsed = card.classList.toggle('collapsed');
            header.setAttribute('aria-expanded', collapsed ? 'false' : 'true');
        };
        header.addEventListener('click', toggleGroup);
        header.addEventListener('keydown', (event) => {
            if (event.key === 'Enter' || event.key === ' ') {
                event.preventDefault();
                toggleGroup();
            }
        });
        container.appendChild(card);
    });

    // Owned here rather than in the template: this is the only place that knows
    // the distinct-type count, and it reruns on every state change.
    const materialsCountEl = document.getElementById('totalMaterialsCount');
    if (materialsCountEl) {
        materialsCountEl.textContent = aggregated.size ? formatInteger(aggregated.size) : '-';
    }

    if (emptyState) {
        emptyState.style.display = 'none';
    }
}

function updateNeededTabFromState(force = false) {
    const neededTab = document.getElementById('tab-needed');
    if (!neededTab) {
        return;
    }
    if (!force && !neededTab.classList.contains('active')) {
        return;
    }
    if (typeof computeNeededPurchases === 'function') {
        computeNeededPurchases();
    }
}

// normalizeOwnedMaterialName / parseOwnedMaterialsInput / buildOwnedTypeLookupFromPayload
// now live in craft_bp_owned.js, which loads first and publishes them as globals.

function buildOwnedMaterialsRemainderRows(ownedData, ownedLookup, remainingOwnedByType, remainingOwnedByName) {
    const remainderRows = [];
    const seenMatchedTypeIds = new Set();
    const chosenTypeIdByName = ownedLookup?.chosenTypeIdByName instanceof Map ? ownedLookup.chosenTypeIdByName : new Map();
    const typeLabelsById = ownedLookup?.typeLabelsById instanceof Map ? ownedLookup.typeLabelsById : new Map();
    const labelsByName = ownedData?.labelsByName instanceof Map ? ownedData.labelsByName : new Map();

    if (!(ownedData?.byName instanceof Map)) {
        return remainderRows;
    }

    ownedData.byName.forEach((_, normalizedName) => {
        const chosenTypeId = Number(chosenTypeIdByName.get(normalizedName) || 0);
        if (chosenTypeId > 0) {
            if (seenMatchedTypeIds.has(chosenTypeId)) {
                return;
            }
            seenMatchedTypeIds.add(chosenTypeId);

            const quantity = Math.max(0, Math.floor(Number(remainingOwnedByType?.get(chosenTypeId) || 0)));
            if (quantity <= 0) {
                return;
            }

            const label = String(
                typeLabelsById.get(chosenTypeId)
                || labelsByName.get(normalizedName)
                || normalizedName
            ).trim();
            if (!label) {
                return;
            }

            remainderRows.push({
                typeId: chosenTypeId,
                name: label,
                quantity,
            });
            return;
        }

        const quantity = Math.max(0, Math.floor(Number(remainingOwnedByName?.get(normalizedName) || 0)));
        if (quantity <= 0) {
            return;
        }

        const label = String(labelsByName.get(normalizedName) || normalizedName).trim();
        if (!label) {
            return;
        }

        remainderRows.push({
            typeId: 0,
            name: label,
            quantity,
        });
    });

    return remainderRows;
}

function getOwnedAllocation({ force = false } = {}) {
    if (window.CraftOwned && typeof window.CraftOwned.computeOwnedAllocation === 'function') {
        return window.CraftOwned.computeOwnedAllocation({ force });
    }
    return null;
}

function invalidateOwnedAllocation() {
    if (window.CraftOwned && typeof window.CraftOwned.invalidateOwnedAllocation === 'function') {
        window.CraftOwned.invalidateOwnedAllocation();
    }
}

/**
 * Flatten the owned-aware allocation into the buy-list shape used by the
 * shopping list and the Plan tab materials list: leaf inputs plus craftables
 * switched to Buy, already net of everything the user owns.
 * Returns null when there is no production tree, so callers can fall back to
 * their own source (same contract as the previous tree walk).
 */
function buildNeededItemsFromAllocation(allocation) {
    if (!allocation) {
        return null;
    }

    const payload = window.BLUEPRINT_DATA || {};
    const rootNodes = Array.isArray(payload.materials_tree) ? payload.materials_tree : [];
    if (rootNodes.length === 0) {
        return null;
    }

    const marketGroupMap = payload.market_group_map || {};
    const typeLabelsById = allocation.ownedLookup && allocation.ownedLookup.typeLabelsById instanceof Map
        ? allocation.ownedLookup.typeLabelsById
        : new Map();
    const results = new Map();

    const addResult = (typeId, qty) => {
        const numericTypeId = Number(typeId) || 0;
        const normalizedQty = Math.max(0, Math.ceil(Number(qty) || 0));
        if (!numericTypeId || normalizedQty <= 0) {
            return;
        }
        const marketGroup = marketGroupMap[numericTypeId] && marketGroupMap[numericTypeId].group_name
            ? String(marketGroupMap[numericTypeId].group_name)
            : '';
        const existing = results.get(numericTypeId) || {
            typeId: numericTypeId,
            typeName: String(
                allocation.typeNamesById.get(numericTypeId)
                || typeLabelsById.get(numericTypeId)
                || ''
            ),
            quantity: 0,
            marketGroup,
            requiredQuantity: Math.max(0, Number(allocation.requiredByType.get(numericTypeId) || 0)),
            ownedQuantity: Math.max(0, Number(allocation.appliedByType.get(numericTypeId) || 0)),
        };
        existing.quantity += normalizedQty;
        results.set(numericTypeId, existing);
    };

    allocation.netLeafNeeds.forEach((qty, typeId) => addResult(typeId, qty));
    allocation.netBuyCraftables.forEach((qty, typeId) => addResult(typeId, qty));

    return Array.from(results.values());
}

function getPurchasePlannerItemsFromDom() {
    const financialBody = document.getElementById('financialItemsBody');
    if (!financialBody) {
        return [];
    }

    const items = [];
    Array.from(financialBody.querySelectorAll('tr[data-type-id]')).forEach((row, index) => {
        if (row.id === 'finalProductRow' || row.classList.contains('final-product-row') || row.getAttribute('data-row-kind') === 'final_product') {
            return;
        }

        const rowKind = String(row.getAttribute('data-row-kind') || 'material').toLowerCase();
        if (rowKind === 'bpc') {
            return;
        }

        const typeId = Number(row.getAttribute('data-type-id')) || 0;
        if (!typeId) {
            return;
        }

        const qtyElement = row.querySelector('[data-qty]');
        const requiredQuantity = Math.max(
            0,
            Math.ceil(
                Number(
                    qtyElement?.getAttribute('data-qty-required')
                    ?? qtyElement?.dataset?.qtyRequired
                    ?? qtyElement?.getAttribute('data-qty')
                    ?? qtyElement?.dataset?.qty
                    ?? 0
                )
            )
        ) || 0;
        if (!requiredQuantity) {
            return;
        }

        const quantity = Math.max(
            0,
            Math.ceil(Number(qtyElement?.getAttribute('data-qty') ?? qtyElement?.dataset?.qty ?? 0))
        ) || 0;
        const ownedQuantity = Math.max(
            0,
            Math.ceil(Number(qtyElement?.getAttribute('data-qty-owned') ?? qtyElement?.dataset?.qtyOwned ?? 0))
        ) || 0;

        const nameElement = row.querySelector('.craft-planner-item-name');
        const fallbackCell = row.querySelector('td');
        const typeName = String(nameElement?.textContent || fallbackCell?.textContent || '').trim();
        if (!typeName) {
            return;
        }

        const realInput = row.querySelector('.real-price');
        const fuzzInput = row.querySelector('.fuzzwork-price');
        const parsedUnitPrice = getCraftPriceInputValue(realInput) || getCraftPriceInputValue(fuzzInput);
        const unitPrice = Number.isFinite(parsedUnitPrice) && parsedUnitPrice > 0 ? parsedUnitPrice : 0;

        items.push({
            typeId,
            name: typeName,
            typeName,
            qty: quantity,
            quantity,
            requiredQuantity,
            ownedQuantity,
            realPrice: getCraftPriceInputValue(realInput),
            fuzzworkPrice: getCraftPriceInputValue(fuzzInput),
            order: index,
            rowKey: String(row.getAttribute('data-row-key') || ''),
            isManualFinancial: row.getAttribute('data-manual-financial') === 'true',
            unitPrice,
        });
    });

    return items;
}

function sortNeededPurchaseRows(rows) {
    const ordering = getDashboardMaterialsOrdering();
    return rows.slice().sort((a, b) => {
        const typeA = Number(a.typeId) || 0;
        const typeB = Number(b.typeId) || 0;

        const dashboardA = ordering.itemOrder.get(typeA);
        const dashboardB = ordering.itemOrder.get(typeB);
        const groupA = (a.marketGroup || ordering.fallbackGroupName);
        const groupB = (b.marketGroup || ordering.fallbackGroupName);

        const groupIdxA = dashboardA
            ? dashboardA.groupIdx
            : (ordering.groupOrder.has(groupA) ? ordering.groupOrder.get(groupA) : Number.POSITIVE_INFINITY);
        const groupIdxB = dashboardB
            ? dashboardB.groupIdx
            : (ordering.groupOrder.has(groupB) ? ordering.groupOrder.get(groupB) : Number.POSITIVE_INFINITY);
        if (groupIdxA !== groupIdxB) {
            return groupIdxA - groupIdxB;
        }

        const itemIdxA = dashboardA ? dashboardA.itemIdx : Number.POSITIVE_INFINITY;
        const itemIdxB = dashboardB ? dashboardB.itemIdx : Number.POSITIVE_INFINITY;
        if (itemIdxA !== itemIdxB) {
            return itemIdxA - itemIdxB;
        }

        const groupCmp = String(groupA).localeCompare(String(groupB), undefined, { sensitivity: 'base' });
        if (groupCmp !== 0) {
            return groupCmp;
        }
        return String(a.name).localeCompare(String(b.name), undefined, { sensitivity: 'base' });
    });
}

function getLeftoverOwnedRows(allocation) {
    if (!allocation) {
        return [];
    }
    // updateFinancialTabFromState() publishes post-manual-row leftovers; fall back
    // to the raw engine remainder when the planner has not rendered yet.
    const byType = allocation.leftoverOwnedByType instanceof Map
        ? allocation.leftoverOwnedByType
        : allocation.remainingOwnedByType;
    const byName = allocation.leftoverOwnedByName instanceof Map
        ? allocation.leftoverOwnedByName
        : allocation.remainingOwnedByName;
    return buildOwnedMaterialsRemainderRows(
        allocation.ownedData,
        allocation.ownedLookup,
        byType,
        byName
    );
}

/**
 * Shopping list state. Demand comes from the shared owned-materials allocation
 * (components consumed first, then raw materials), so it always agrees with the
 * Purchase Planner and the Buy BPCs tab.
 */
function buildNeededPurchasesState() {
    const allocation = getOwnedAllocation();
    const plannerItems = getPurchasePlannerItemsFromDom();
    const usingPlannerItems = plannerItems.length > 0;
    const committedMap = CRAFT_BUYBACK_STATE.committedPurchases || {};

    if (!allocation) {
        const rows = plannerItems.map((item) => {
            const typeId = Number(item.typeId ?? item.type_id) || 0;
            const committed = committedMap[String(typeId)];
            const boughtQty = committed ? (Number(committed.quantity) || 0) : 0;
            const originalQty = Math.max(0, Math.ceil(Number(item.qty) || 0));
            const netQty = Math.max(0, originalQty - boughtQty);
            return {
                ...item,
                qty: netQty,
                requiredQuantity: originalQty,
                boughtQuantity: boughtQty,
            };
        });
        return {
            ownedData: { byName: new Map(), labelsByName: new Map(), malformedLines: [] },
            ownedLookup: { byType: new Map(), matchedNames: new Set(), unresolvedNames: [] },
            rowsToDisplay: rows,
            usingPlannerItems,
            leftoverOwnedRows: [],
        };
    }

    const ownedData = allocation.ownedData;
    const ownedLookup = allocation.ownedLookup;
    const treeItems = buildNeededItemsFromAllocation(allocation);

    // No production tree to walk: fall back to the planner rows, which already
    // carry their owned coverage from updateFinancialTabFromState().
    if (!Array.isArray(treeItems)) {
        const rows = plannerItems.map((item) => {
            const typeId = Number(item.typeId ?? item.type_id) || 0;
            const committed = committedMap[String(typeId)];
            const boughtQty = committed ? (Number(committed.quantity) || 0) : 0;
            const originalQty = Math.max(0, Math.ceil(Number(item.qty) || 0));
            const netQty = Math.max(0, originalQty - boughtQty);
            return {
                ...item,
                qty: netQty,
                requiredQuantity: Math.max(0, Math.ceil(Number(item.requiredQuantity ?? item.quantity ?? originalQty) || 0)),
                boughtQuantity: boughtQty,
            };
        }).filter((item) => Number(item.qty) > 0 || item.boughtQuantity > 0);
        return {
            ownedData,
            ownedLookup,
            rowsToDisplay: rows,
            usingPlannerItems,
            leftoverOwnedRows: getLeftoverOwnedRows(allocation),
        };
    }

    // Keep prices and other planner-only metadata from the financial rows.
    const plannerByType = new Map(
        plannerItems.map((item) => [Number(item.typeId ?? item.type_id), item])
    );

    const aggregated = new Map();
    treeItems.forEach((item) => {
        const typeId = Number(item.typeId ?? item.type_id) || 0;
        if (!typeId) {
            return;
        }
        const qty = Math.max(0, Math.ceil(Number(item.quantity ?? item.qty ?? 0))) || 0;
        const plannerItem = plannerByType.get(typeId);
        const name = String(item.typeName || item.type_name || '');
        const marketGroup = String(item.marketGroup || item.market_group || '');
        const committed = committedMap[String(typeId)];
        const boughtQty = committed ? (Number(committed.quantity) || 0) : 0;

        const existing = aggregated.get(typeId) || {
            typeId,
            name,
            qty: 0,
            requiredQuantity: 0,
            ownedQuantity: 0,
            boughtQuantity: 0,
            surplus: 0,
            marketGroup,
            unitPrice: Number(plannerItem && plannerItem.unitPrice) || 0,
        };
        existing.qty += qty;
        existing.requiredQuantity += Math.max(0, Math.ceil(Number(item.requiredQuantity ?? item.quantity ?? qty) || 0));
        existing.ownedQuantity += Math.max(0, Math.ceil(Number(item.ownedQuantity) || 0));
        existing.boughtQuantity = boughtQty;
        existing.surplus += Math.max(0, Math.ceil(Number(item.surplus) || 0));
        if (!existing.name && name) {
            existing.name = name;
        }
        if (!existing.marketGroup && marketGroup) {
            existing.marketGroup = marketGroup;
        }
        aggregated.set(typeId, existing);
    });

    const rows = Array.from(aggregated.values()).map((row) => {
        const netQty = Math.max(0, row.qty - row.boughtQuantity);
        return {
            ...row,
            qty: netQty,
        };
    }).filter((row) => row.qty > 0 || row.boughtQuantity > 0);

    return {
        ownedData,
        ownedLookup,
        rowsToDisplay: sortNeededPurchaseRows(rows),
        usingPlannerItems,
        leftoverOwnedRows: getLeftoverOwnedRows(allocation),
    };
}

/**
 * Compute needed purchase list based on user selections
 */
function computeNeededPurchases() {
    const tbody = document.querySelector('#needed-table tbody');
    const totalEl = document.querySelector('.purchase-total');
    const ownedSummaryEl = document.getElementById('ownedMaterialsSummary');
    if (!tbody) {
        return;
    }

    // Rows are rebuilt below; dispose their popovers first so none is left
    // floating detached from its (removed) badge.
    if (window.bootstrap && bootstrap.Popover) {
        tbody.querySelectorAll('.craft-buyback-badge, .craft-buyback-owned-dash').forEach((badge) => {
            const popover = bootstrap.Popover.getInstance(badge);
            if (popover) {
                popover.dispose();
            }
        });
    }
    tbody.innerHTML = '';
    if (totalEl) {
        totalEl.textContent = formatPrice(0);
    }

    const api = window.SimulationAPI;
    if (!api || typeof api.getNeededMaterials !== 'function') {
        return;
    }

    const neededState = buildNeededPurchasesState();
    const ownedData = neededState.ownedData;
    const ownedLookup = neededState.ownedLookup;
    const rowsToDisplay = neededState.rowsToDisplay;
    const usingPlannerItems = neededState.usingPlannerItems;

    CRAFT_COMPUTED_NEEDED_ROWS = rowsToDisplay.map((item) => ({
        typeId: Number(item.typeId) || 0,
        typeName: item.name || item.typeName || item.type_name || '',
        quantity: Number(item.qty) || 0,
        marketGroup: item.marketGroup || item.market_group || '',
    }));
    const matchedOwnedNames = ownedLookup.matchedNames;
    const unmatchedOwnedNames = ownedLookup.unresolvedNames.slice();

    if (ownedSummaryEl) {
        if (ownedData.byName.size === 0 && ownedData.malformedLines.length === 0) {
            ownedSummaryEl.textContent = '';
        } else {
            const matchedCount = matchedOwnedNames.size;
            const unmatchedCount = unmatchedOwnedNames.length;
            const malformedCount = ownedData.malformedLines.length;
            const malformedSuffix = malformedCount > 0
                ? ` ${__('Ignored malformed lines')}: ${ownedData.malformedLines.join(', ')}.`
                : '';
            const unmatchedSuffix = unmatchedCount > 0
                ? ` ${__('Unmatched items')}: ${unmatchedOwnedNames.join(', ')}.`
                : '';
            ownedSummaryEl.textContent = `${__('Owned materials applied')}: ${matchedCount} ${__('matched')}, ${unmatchedCount} ${__('unmatched')}.${malformedSuffix}${unmatchedSuffix}`;
        }
    }

    const typeIds = rowsToDisplay.map(r => String(r.typeId));

    // Ensure we have fuzzwork prices where possible, but keep real prices as user overrides.
    const ensurePrices = (typeIdsToFetch) => {
        if (usingPlannerItems) {
            return Promise.resolve({});
        }
        if (!typeIdsToFetch || typeIdsToFetch.length === 0) {
            return Promise.resolve({});
        }
        if (typeof fetchAllPrices !== 'function') {
            return Promise.resolve({});
        }
        return fetchAllPrices(typeIdsToFetch).then((prices) => {
            try {
                typeIdsToFetch.forEach((tid) => {
                    const raw = prices[tid] ?? prices[String(parseInt(tid, 10))];
                    const price = raw != null ? (parseFloat(raw) || 0) : 0;
                    if (price > 0 && api && typeof api.setPrice === 'function') {
                        api.setPrice(tid, 'fuzzwork', price);
                    }
                });
            } catch (e) {
                // ignore
            }
            return prices || {};
        });
    };

    ensurePrices(typeIds).finally(() => {
        let totalCost = 0;
        rowsToDisplay.forEach((item) => {
            const storedUnitPrice = Number(item.unitPrice);
            const unitInfo = (api && typeof api.getPrice === 'function') ? api.getPrice(item.typeId, 'buy') : { value: 0 };
            const apiUnit = unitInfo && typeof unitInfo.value === 'number' ? unitInfo.value : 0;
            const unit = storedUnitPrice > 0 ? storedUnitPrice : apiUnit;
            const line = (unit > 0 ? unit : 0) * item.qty;
            totalCost += line;
            const needed = Math.max(0, Math.ceil(Number(item.requiredQuantity ?? item.qty) || 0));
            const owned = Math.max(0, Math.ceil(Number(item.ownedQuantity) || 0));
            const bought = Math.max(0, Math.ceil(Number(item.boughtQuantity) || 0));
            const surplus = Math.max(0, Math.ceil(Number(item.surplus) || 0));

            const tr = document.createElement('tr');
            tr.dataset.typeId = String(Number(item.typeId) || 0);
            // Icons and text carry the meaning, not colour alone. Surplus is
            // deliberately styled as informational because it is excluded from
            // profit; a zero value is muted so the eye goes to real numbers.
            const zero = (value) => (value > 0 ? '' : ' text-muted opacity-50');
            const buyQtyHtml = item.qty > 0 ? `
                <span class="badge bg-primary text-white craft-buy-qty" aria-label="${escapeHtml(__('To buy'))}: ${formatInteger(item.qty)}">
                    <i class="fas fa-cart-plus me-1" aria-hidden="true"></i>${formatInteger(item.qty)}
                </span>
                ${bought > 0 ? `<div class="text-xs text-info mt-1"><i class="fas fa-check-circle me-1"></i>${formatInteger(bought)} ${escapeHtml(__('bought from buyback'))}</div>` : ''}
            ` : `
                <span class="badge bg-success text-white craft-buy-qty" aria-label="${escapeHtml(__('Fulfilled from buyback'))}">
                    <i class="fas fa-check-circle me-1" aria-hidden="true"></i>${escapeHtml(__('Fulfilled'))}
                </span>
                <div class="text-xs text-success mt-1">${formatInteger(bought)} ${escapeHtml(__('bought from buyback'))}</div>
            `;

            tr.innerHTML = `
                <td>
                    <div class="d-flex align-items-center gap-2">
                        <img src="https://images.evetech.net/types/${item.typeId}/icon?size=32" alt="" class="eve-type-icon eve-type-icon--28" onerror="this.style.display='none';">
                        <span class="craft-item-name">${escapeHtml(item.name || String(item.typeId))}</span>
                    </div>
                </td>
                <td class="text-end craft-needed-qty${zero(needed)}" data-qty-needed="${needed}">
                    ${formatInteger(needed)}
                </td>
                <td class="text-end craft-owned-qty${zero(owned)}" data-qty-owned="${owned}">
                    ${owned > 0 ? `<i class="fas fa-box-open me-1" aria-hidden="true"></i>` : ''}${formatInteger(owned)}
                </td>
                <td class="text-end" data-qty="${item.qty}" data-qty-buy="${item.qty}">
                    ${buyQtyHtml}
                </td>
                <td class="text-end craft-surplus-qty${zero(surplus)}" data-qty-surplus="${surplus}">
                    ${surplus > 0 ? `<i class="fas fa-arrow-up-right-dots me-1" aria-hidden="true"></i>` : ''}${formatInteger(surplus)}
                </td>
                <td class="text-end">${formatPrice(unit)}</td>
                <td class="text-end fw-semibold">${formatPrice(line)}</td>
                <td class="text-center text-xs craft-buyback-cell">
                    <span class="craft-buyback-slot d-inline-flex flex-column gap-1 text-start" data-export-ignore></span>
                </td>
            `;
            tbody.appendChild(tr);
        });

        // rowsToDisplay.length is the "items still to buy" count; it was already
        // computed here and thrown away.
        const activeNeededRows = rowsToDisplay.filter((item) => Number(item.qty) > 0);
        const neededCountEl = document.getElementById('shoppingItemsNeededCount');
        if (neededCountEl) {
            neededCountEl.textContent = formatInteger(activeNeededRows.length);
        }

        if (totalEl) {
            totalEl.textContent = formatPrice(totalCost);
        }
        decorateNeededRowsWithBuyback(rowsToDisplay);
        if (typeof scheduleImportFeesRecalculation === 'function') {
            scheduleImportFeesRecalculation({ syncActual: true });
        }
        if (typeof updateMaterialsTabFromState === 'function') {
            updateMaterialsTabFromState();
        }
    });
}

// ==================== BUYBACK ORDERS FROM THE SHOPPING LIST ====================
//
// Needed items the hub's buyback has in stock get a badge that opens a popover
// and then a confirmation modal. Orders go through the buyback's own order
// service (server side); here we only track which simulator-created orders are
// still pending. Pending quantity is shown on its own and never added to Owned:
// the order workflow, not the simulator, decides when goods exist.

const CRAFT_BUYBACK_STATE = {
    availability: null,
    availabilityKey: '',
    fetchedAtMs: 0,
    loading: null,
    orders: [],
    committedPurchases: {},
};
const CRAFT_BUYBACK_AVAILABILITY_TTL_MS = 60000;

function getBuybackStorageKey() {
    const blueprintTypeId = Number(window.BLUEPRINT_DATA?.type_id || window.BLUEPRINT_DATA?.bp_type_id || 0) || 0;
    return `indyHubSimBuybackOrders:${blueprintTypeId}`;
}

function getBuybackCommittedStorageKey() {
    const blueprintTypeId = Number(window.BLUEPRINT_DATA?.type_id || window.BLUEPRINT_DATA?.bp_type_id || 0) || 0;
    return `indyHubSimCommittedBuyback:${blueprintTypeId}`;
}

function normalizeBuybackOrders(raw) {
    return (Array.isArray(raw) ? raw : [])
        .map((entry) => ({
            order_id: Number(entry?.order_id) || 0,
            type_id: Number(entry?.type_id) || 0,
            quantity: Math.max(0, Math.floor(Number(entry?.quantity) || 0)),
            reference: String(entry?.reference || '').slice(0, 64),
            progress: ['pending', 'delivered', 'failed'].includes(entry?.progress) ? entry.progress : 'pending',
            status_label: String(entry?.status_label || '').slice(0, 120),
            detail_url: String(entry?.detail_url || '').startsWith('/') ? String(entry.detail_url) : '',
        }))
        .filter((entry) => entry.order_id > 0 && entry.type_id > 0 && entry.quantity > 0)
        .slice(0, 50);
}

function saveBuybackOrders() {
    try {
        window.localStorage.setItem(getBuybackStorageKey(), JSON.stringify(CRAFT_BUYBACK_STATE.orders));
    } catch (error) {
        // Storage can be full or disabled; the saved simulation still has it.
    }
}

function loadBuybackOrdersFromStorage() {
    try {
        CRAFT_BUYBACK_STATE.orders = normalizeBuybackOrders(
            JSON.parse(window.localStorage.getItem(getBuybackStorageKey()) || '[]')
        );
    } catch (error) {
        CRAFT_BUYBACK_STATE.orders = [];
    }
}

function saveCommittedBuybackToStorage() {
    try {
        window.localStorage.setItem(getBuybackCommittedStorageKey(), JSON.stringify(CRAFT_BUYBACK_STATE.committedPurchases || {}));
    } catch (error) {
        // Storage can be full or disabled; the saved simulation still has it.
    }
}

function loadCommittedBuybackFromStorage() {
    try {
        const raw = window.localStorage.getItem(getBuybackCommittedStorageKey());
        CRAFT_BUYBACK_STATE.committedPurchases = raw ? JSON.parse(raw) : {};
    } catch (error) {
        CRAFT_BUYBACK_STATE.committedPurchases = {};
    }
}

function collectBuybackOrdersSnapshot() {
    return cloneCraftUiJsonValue(CRAFT_BUYBACK_STATE.orders, []);
}

function applyBuybackOrdersSnapshot(snapshot) {
    if (!Array.isArray(snapshot)) {
        return;
    }
    CRAFT_BUYBACK_STATE.orders = normalizeBuybackOrders(snapshot);
    saveBuybackOrders();
}

function collectCommittedBuybackSnapshot() {
    return cloneCraftUiJsonValue(CRAFT_BUYBACK_STATE.committedPurchases || {}, {});
}

function applyCommittedBuybackSnapshot(snapshot) {
    if (snapshot && typeof snapshot === 'object' && !Array.isArray(snapshot)) {
        CRAFT_BUYBACK_STATE.committedPurchases = cloneCraftUiJsonValue(snapshot, {});
        saveCommittedBuybackToStorage();
    }
}

function commitSingleBuybackPurchase({ typeId, typeName = '', quantity = 1, unitPrice = 0 }) {
    const tid = Number(typeId) || 0;
    const qty = Math.max(1, Math.floor(Number(quantity) || 1));
    const price = Math.max(0, Number(unitPrice) || 0);
    if (!tid) return;

    if (!CRAFT_BUYBACK_STATE.committedPurchases) {
        CRAFT_BUYBACK_STATE.committedPurchases = {};
    }

    const key = String(tid);
    const existing = CRAFT_BUYBACK_STATE.committedPurchases[key] || {
        typeId: tid,
        typeName: typeName || `Type ${tid}`,
        quantity: 0,
        cost: 0,
        details: [],
    };
    existing.quantity += qty;
    existing.cost += qty * price;
    existing.details.push({
        source: 'direct',
        quantity: qty,
        unitPrice: price,
        cost: qty * price,
    });
    CRAFT_BUYBACK_STATE.committedPurchases[key] = existing;
    saveCommittedBuybackToStorage();
}

function commitBuybackPurchasesFromChecks(checkedBoxes) {
    if (!checkedBoxes || checkedBoxes.length === 0) return false;

    if (!CRAFT_BUYBACK_STATE.committedPurchases) {
        CRAFT_BUYBACK_STATE.committedPurchases = {};
    }

    const directPurchases = [];
    const orePurchases = [];

    checkedBoxes.forEach((chk) => {
        const typeId = Number(chk.dataset.typeId) || 0;
        const typeName = String(chk.dataset.typeName || `Type ${typeId}`);
        const quantity = Math.max(1, Math.floor(Number(chk.dataset.quantity) || 1));
        const unitPrice = Math.max(0, Number(chk.dataset.unitPrice) || 0);
        const isOre = chk.classList.contains('craft-buyback-ore-check') || Boolean(chk.dataset.targetMineralId);

        if (isOre) {
            const targetMineralId = Number(chk.dataset.targetMineralId) || 0;
            const portionSize = Math.max(1, Number(chk.dataset.portionSize) || 100);
            const yieldPerPortion = Math.max(0, Number(chk.dataset.yieldPerPortion) || 0);
            let mineralYields = {};
            try {
                mineralYields = JSON.parse(chk.dataset.mineralYields || '{}');
            } catch (e) {
                if (targetMineralId > 0 && yieldPerPortion > 0) {
                    mineralYields = { [targetMineralId]: yieldPerPortion };
                }
            }
            orePurchases.push({
                oreTypeId: typeId,
                oreTypeName: typeName,
                oreQuantity: quantity,
                oreUnitPrice: unitPrice,
                oreCost: quantity * unitPrice,
                targetMineralId,
                portionSize,
                mineralYields,
            });
        } else {
            directPurchases.push({
                typeId,
                typeName,
                quantity,
                unitPrice,
                cost: quantity * unitPrice,
            });
        }
    });

    directPurchases.forEach((p) => {
        const key = String(p.typeId);
        const existing = CRAFT_BUYBACK_STATE.committedPurchases[key] || {
            typeId: p.typeId,
            typeName: p.typeName,
            quantity: 0,
            cost: 0,
            details: [],
        };
        existing.quantity += p.quantity;
        existing.cost += p.cost;
        existing.details.push({
            source: 'direct',
            quantity: p.quantity,
            unitPrice: p.unitPrice,
            cost: p.cost,
        });
        CRAFT_BUYBACK_STATE.committedPurchases[key] = existing;
    });

    orePurchases.forEach((p) => {
        const portions = p.oreQuantity / p.portionSize;
        const yieldKeys = Object.keys(p.mineralYields);
        yieldKeys.forEach((mIdStr) => {
            const mId = Number(mIdStr) || 0;
            const yieldPerPortion = Number(p.mineralYields[mIdStr]) || 0;
            const mineralYield = Math.floor(portions * yieldPerPortion);
            if (mId > 0 && mineralYield > 0) {
                const key = String(mId);
                const existing = CRAFT_BUYBACK_STATE.committedPurchases[key] || {
                    typeId: mId,
                    typeName: '',
                    quantity: 0,
                    cost: 0,
                    details: [],
                };
                existing.quantity += mineralYield;
                const isPrimary = (p.targetMineralId === mId) || (yieldKeys.length === 1);
                const allocatedCost = isPrimary ? p.oreCost : 0;
                existing.cost += allocatedCost;
                existing.details.push({
                    source: 'ore',
                    oreTypeId: p.oreTypeId,
                    oreTypeName: p.oreTypeName,
                    oreQuantity: p.oreQuantity,
                    mineralYield,
                    cost: allocatedCost,
                });
                CRAFT_BUYBACK_STATE.committedPurchases[key] = existing;
            }
        });
    });

    saveCommittedBuybackToStorage();
    return true;
}

function applyCommittedBuybackNoteToRow(row, typeId) {
    if (!row || !typeId) return;
    const committed = CRAFT_BUYBACK_STATE.committedPurchases?.[String(typeId)];
    let noteEl = row.querySelector('.craft-buyback-status-note');
    if (!committed || Number(committed.quantity) <= 0) {
        if (noteEl) noteEl.remove();
        return;
    }

    const boughtQty = Number(committed.quantity) || 0;
    const boughtCost = Number(committed.cost) || 0;
    const qtyCell = row.querySelector('.craft-financial-qty-cell') || row.querySelector('td[data-qty]');
    const payableQty = Math.max(0, Math.ceil(Number(qtyCell?.dataset?.qtyPay || qtyCell?.dataset?.qty || 0)));
    const requiredQty = Math.max(0, Math.ceil(Number(qtyCell?.dataset?.qtyRequired || payableQty)));
    const neededQty = payableQty > 0 ? payableQty : requiredQty;
    const fuzzInput = row.querySelector('.fuzzwork-price');
    const marketPrice = getCraftPriceInputValue(fuzzInput) || 0;

    if (!noteEl) {
        const wrap = row.querySelector('.craft-planner-item-name-wrap') || row.querySelector('td:first-child');
        if (wrap) {
            noteEl = document.createElement('div');
            noteEl.className = 'craft-buyback-status-note text-xs mt-1';
            wrap.appendChild(noteEl);
        }
    }

    if (noteEl) {
        if (neededQty > 0 && boughtQty >= neededQty) {
            noteEl.className = 'craft-buyback-status-note text-success text-xs mt-1';
            noteEl.innerHTML = `<i class="fas fa-check-circle me-1"></i>${formatInteger(Math.min(boughtQty, neededQty))} ${escapeHtml(__('bought from buyback'))} (${formatPrice(boughtCost)})`;
        } else if (neededQty > 0 && boughtQty < neededQty) {
            const remainingQty = Math.max(0, neededQty - boughtQty);
            const remainingCost = remainingQty * marketPrice;
            noteEl.className = 'craft-buyback-status-note text-info text-xs mt-1';
            noteEl.innerHTML = `<i class="fas fa-info-circle me-1"></i><strong>${formatInteger(boughtQty)}</strong> ${escapeHtml(__('bought from buyback'))}, <strong>${formatPrice(remainingCost)}</strong> ${escapeHtml(__('estimated cost left'))} (${formatInteger(remainingQty)} ${escapeHtml(__('units'))})`;
        } else {
            noteEl.className = 'craft-buyback-status-note text-info text-xs mt-1';
            noteEl.innerHTML = `<i class="fas fa-layer-group me-1"></i><strong>${formatInteger(boughtQty)}</strong> ${escapeHtml(__('bought from buyback'))} (${formatPrice(boughtCost)})`;
        }
    }
}

function applyCommittedBuybackToSimulation() {
    const committedMap = CRAFT_BUYBACK_STATE.committedPurchases || {};
    const financialBody = document.getElementById('financialItemsBody');
    if (!financialBody) return;

    Object.keys(committedMap).forEach((typeIdStr) => {
        const typeId = Number(typeIdStr) || 0;
        const committed = committedMap[typeIdStr];
        if (!typeId || !committed || committed.quantity <= 0) return;

        const row = financialBody.querySelector(`tr[data-type-id="${typeId}"]`);
        if (!row) return;

        const qtyCell = row.querySelector('.craft-financial-qty-cell') || row.querySelector('[data-qty]');
        const payableQty = Math.max(0, Math.ceil(Number(qtyCell?.dataset?.qtyPay || qtyCell?.dataset?.qty || 0)));
        const requiredQty = Math.max(0, Math.ceil(Number(qtyCell?.dataset?.qtyRequired || payableQty)));
        const neededQty = payableQty > 0 ? payableQty : requiredQty;

        const fuzzInput = row.querySelector('.fuzzwork-price');
        const realInput = row.querySelector('.real-price');
        if (!realInput) return;

        const marketPrice = getCraftPriceInputValue(fuzzInput) || 0;
        const boughtQty = Number(committed.quantity) || 0;
        const boughtCost = Number(committed.cost) || 0;

        let effectiveUnitPrice = 0;

        if (neededQty > 0) {
            if (boughtQty >= neededQty) {
                effectiveUnitPrice = boughtCost > 0 ? (boughtCost / neededQty) : (marketPrice > 0 ? marketPrice : 0);
            } else {
                const remainingQty = Math.max(0, neededQty - boughtQty);
                const remainingCost = remainingQty * marketPrice;
                const totalLineCost = boughtCost + remainingCost;
                effectiveUnitPrice = totalLineCost / neededQty;
            }
        } else if (boughtQty > 0) {
            effectiveUnitPrice = boughtCost / boughtQty;
        }

        if (effectiveUnitPrice > 0) {
            setCraftPriceInputValue(realInput, effectiveUnitPrice);
            updatePriceInputManualState(realInput, true);
            if (window.SimulationAPI && typeof window.SimulationAPI.setPrice === 'function') {
                window.SimulationAPI.setPrice(typeId, 'real', effectiveUnitPrice);
            }
        }

        applyCommittedBuybackNoteToRow(row, typeId);
    });
}

function getPendingBuybackQuantity(typeId) {
    return CRAFT_BUYBACK_STATE.orders
        .filter((entry) => entry.type_id === Number(typeId) && entry.progress === 'pending')
        .reduce((total, entry) => total + entry.quantity, 0);
}

async function fetchBuybackAvailability(typeIds, { force = false } = {}) {
    const endpoint = String(window.BLUEPRINT_DATA?.urls?.buyback_availability || '').trim();
    if (!endpoint) {
        return null;
    }
    const ids = Array.from(new Set(typeIds.map((id) => Number(id) || 0).filter((id) => id > 0))).sort((a, b) => a - b);
    const orderIds = CRAFT_BUYBACK_STATE.orders.map((entry) => entry.order_id);
    const refineRate = getRefineRateValue();
    const reprocessorProfileId = getSelectedReprocessorProfileId();
    const key = `${ids.join(',')}|${orderIds.join(',')}|${refineRate}|${reprocessorProfileId || ''}`;
    const fresh = Date.now() - CRAFT_BUYBACK_STATE.fetchedAtMs < CRAFT_BUYBACK_AVAILABILITY_TTL_MS;
    if (!force && CRAFT_BUYBACK_STATE.availability && CRAFT_BUYBACK_STATE.availabilityKey === key && fresh) {
        return CRAFT_BUYBACK_STATE.availability;
    }
    if (CRAFT_BUYBACK_STATE.loading && CRAFT_BUYBACK_STATE.availabilityKey === key) {
        return CRAFT_BUYBACK_STATE.loading;
    }
    const url = new URL(endpoint, window.location.origin);
    url.searchParams.set('type_ids', ids.join(','));
    if (orderIds.length > 0) {
        url.searchParams.set('order_ids', orderIds.join(','));
    }
    if (refineRate > 0) {
        url.searchParams.set('refine_rate', String(refineRate));
    }
    if (reprocessorProfileId) {
        url.searchParams.set('reprocessor_profile_id', String(reprocessorProfileId));
    }
    CRAFT_BUYBACK_STATE.availabilityKey = key;
    CRAFT_BUYBACK_STATE.loading = fetch(url.toString(), { credentials: 'same-origin' })
        .then((response) => (response.ok ? response.json() : null))
        .then((payload) => {
            if (payload) {
                CRAFT_BUYBACK_STATE.availability = payload;
                CRAFT_BUYBACK_STATE.fetchedAtMs = Date.now();
                reconcileBuybackOrders(payload.orders);
            }
            return payload;
        })
        .catch(() => null)
        .finally(() => {
            CRAFT_BUYBACK_STATE.loading = null;
        });
    return CRAFT_BUYBACK_STATE.loading;
}

// Authoritative order data wins: failed orders are dropped, delivered ones are
// relabelled but still not counted as owned, and orders the server no longer
// returns for this user are forgotten.
function reconcileBuybackOrders(serverOrders) {
    if (!Array.isArray(serverOrders)) {
        return;
    }
    const byId = new Map(serverOrders.map((order) => [Number(order?.id) || 0, order]));
    const next = [];
    CRAFT_BUYBACK_STATE.orders.forEach((entry) => {
        const order = byId.get(entry.order_id);
        if (!order || order.progress === 'failed') {
            return;
        }
        next.push({ ...entry, progress: order.progress, status_label: String(order.status_label || '') });
    });
    CRAFT_BUYBACK_STATE.orders = normalizeBuybackOrders(next);
    saveBuybackOrders();
}

function describeBuybackItem(item) {
    const priceSource = item.price_source === 'buyback_override' ? __('hub price override') : __('hub market price');
    return `${formatInteger(item.available_quantity)} ${__('available')} - ${formatPrice(Number(item.unit_price) || 0)} ${__('each')} (${priceSource})`;
}

function isCraftRowCoveredByOwned(tr) {
    if (!tr) {
        return false;
    }
    const qtyCell = tr.querySelector('.craft-financial-qty-cell') || tr.querySelector('td[data-qty]');
    const buyCell = tr.querySelector('[data-qty-buy]') || qtyCell;
    const neededCell = tr.querySelector('[data-qty-needed]');
    const ownedCell = tr.querySelector('[data-qty-owned]');

    const reqQty = Number(
        qtyCell?.dataset?.qtyRequired
        ?? neededCell?.dataset?.qtyNeeded
        ?? 0
    );
    const ownedQty = Number(
        qtyCell?.dataset?.qtyOwned
        ?? ownedCell?.dataset?.qtyOwned
        ?? 0
    );
    const payQty = Number(
        buyCell?.dataset?.qtyPay
        ?? buyCell?.dataset?.qtyBuy
        ?? buyCell?.dataset?.qty
        ?? (reqQty > 0 ? Math.max(0, reqQty - ownedQty) : 0)
    );

    if (reqQty > 0 && ownedQty >= reqQty) {
        return true;
    }
    if (ownedQty > 0 && payQty <= 0) {
        return true;
    }
    return false;
}

function getRowNeededQuantity(tr) {
    if (!tr) {
        return 0;
    }
    const qtyCell = tr.querySelector('.craft-financial-qty-cell');
    if (qtyCell) {
        const pay = Number(qtyCell.dataset.qtyPay ?? qtyCell.dataset.qty);
        if (!isNaN(pay) && pay > 0) return Math.ceil(pay);
        const req = Number(qtyCell.dataset.qtyRequired);
        const owned = Number(qtyCell.dataset.qtyOwned || 0);
        if (!isNaN(req) && req > 0) return Math.max(0, Math.ceil(req - owned));
    }
    const buyCell = tr.querySelector('[data-qty-buy]') || tr.querySelector('[data-qty]');
    if (buyCell) {
        const val = Number(buyCell.dataset.qtyBuy ?? buyCell.dataset.qty);
        if (!isNaN(val) && val > 0) return Math.ceil(val);
    }
    const typeId = Number(tr.dataset.typeId) || 0;
    const neededRow = (CRAFT_COMPUTED_NEEDED_ROWS || []).find((r) => r.typeId === typeId);
    if (neededRow && Number(neededRow.qty) > 0) {
        return Math.ceil(Number(neededRow.qty));
    }
    return 0;
}

function handleCreateBuybackOrder(button) {
    const table = button ? button.closest('table') : null;
    const container = table || document;
    let checkedBoxes = Array.from(container.querySelectorAll('.craft-buyback-order-check:checked'));

    if (checkedBoxes.length === 0) {
        checkedBoxes = Array.from(document.querySelectorAll('.craft-buyback-order-check:checked'));
    }

    if (checkedBoxes.length === 0) {
        if (typeof showToast === 'function') {
            showToast(__('Please check at least one buyback item to add to your order.'), false);
        } else {
            alert(__('Please check at least one buyback item to add to your order.'));
        }
        return;
    }

    // 1. Commit buyback purchases to simulation state
    commitBuybackPurchasesFromChecks(checkedBoxes);
    applyCommittedBuybackToSimulation();

    if (typeof recalcFinancials === 'function') {
        recalcFinancials();
    }
    if (typeof scheduleImportFeesRecalculation === 'function') {
        scheduleImportFeesRecalculation({ syncActual: false });
    }
    if (typeof computeNeededPurchases === 'function') {
        computeNeededPurchases();
    }
    if (typeof updateMineralConversionActionButtons === 'function') {
        updateMineralConversionActionButtons();
    }
    if (typeof scheduleCraftUiStateSave === 'function') {
        scheduleCraftUiStateSave();
    }

    const itemsMap = new Map();
    checkedBoxes.forEach((chk) => {
        const typeId = Number(chk.dataset.typeId) || 0;
        const typeName = String(chk.dataset.typeName || `Type ${typeId}`);
        const quantity = Math.max(1, Math.floor(Number(chk.dataset.quantity) || 1));
        if (typeId > 0 && quantity > 0) {
            if (!itemsMap.has(typeId)) {
                itemsMap.set(typeId, {
                    type_id: typeId,
                    type_name: typeName,
                    quantity: quantity,
                });
            } else {
                const existing = itemsMap.get(typeId);
                existing.quantity = existing.quantity + quantity;
            }
        }
    });

    // Clear staged checkbox state
    checkedBoxes.forEach((chk) => {
        chk.checked = false;
        const opt = chk.closest('.craft-buyback-option');
        if (opt) {
            opt.classList.remove('is-selected');
        }
    });
    syncBuybackOreVisibilityAndExclusivity();
    updateBuybackRunningTallies();

    const itemsToPrefill = Array.from(itemsMap.values());
    if (itemsToPrefill.length === 0) {
        return;
    }

    const prefillPayload = JSON.stringify({ items: itemsToPrefill });
    try {
        sessionStorage.setItem('indyHubMaterialExchangeBuyPrefill', prefillPayload);
        localStorage.setItem('indyHubMaterialExchangeBuyPrefill', prefillPayload);
    } catch (e) {
        console.error('Failed to set buy order prefill storage', e);
    }

    const buyUrl = (window.BLUEPRINT_DATA && window.BLUEPRINT_DATA.urls && window.BLUEPRINT_DATA.urls.material_exchange_buy)
        || (CRAFT_BUYBACK_STATE.availability && CRAFT_BUYBACK_STATE.availability.buy_page_url)
        || '/indy_hub/material-exchange/buy/';

    window.open(buyUrl, '_blank');
}

function syncBuybackOreVisibilityAndExclusivity() {
    const selectedOreTypeIds = new Set();
    document.querySelectorAll('.craft-buyback-ore-check:checked').forEach((chk) => {
        const oreTypeId = Number(chk.dataset.typeId) || 0;
        if (oreTypeId > 0) {
            selectedOreTypeIds.add(oreTypeId);
        }
    });

    document.querySelectorAll('.craft-buyback-ore-option').forEach((opt) => {
        const chk = opt.querySelector('.craft-buyback-ore-check');
        if (!chk) return;
        const oreTypeId = Number(chk.dataset.typeId) || 0;
        if (chk.checked) {
            opt.classList.remove('d-none');
        } else if (selectedOreTypeIds.has(oreTypeId)) {
            opt.classList.add('d-none');
        } else {
            opt.classList.remove('d-none');
        }
    });

    document.querySelectorAll('.craft-buyback-slot').forEach((slot) => {
        const visibleOreChecks = Array.from(slot.querySelectorAll('.craft-buyback-ore-option:not(.d-none) .craft-buyback-ore-check'));
        const checkAllBtn = slot.querySelector('.craft-buyback-check-all-btn');
        const uncheckAllBtn = slot.querySelector('.craft-buyback-uncheck-all-btn');
        if (checkAllBtn && uncheckAllBtn) {
            const allChecked = visibleOreChecks.length > 0 && visibleOreChecks.every((c) => c.checked);
            const noneChecked = visibleOreChecks.every((c) => !c.checked);
            checkAllBtn.disabled = visibleOreChecks.length === 0 || allChecked;
            uncheckAllBtn.disabled = noneChecked;
        }
    });
}

function updateBuybackRunningTallies() {
    const directMineralTotals = new Map();
    const oreTotalsByType = new Map();
    const mineralCosts = new Map();
    let totalOrderCostIsk = 0;
    let totalOreUnits = 0;
    const checkedInputs = Array.from(document.querySelectorAll('.craft-buyback-order-check:checked'));

    checkedInputs.forEach((input) => {
        const typeId = Number(input.dataset.typeId) || 0;
        const qty = Math.max(1, Math.floor(Number(input.dataset.quantity) || 1));
        const unitPrice = Math.max(0, Number(input.dataset.unitPrice) || 0);
        const itemCost = qty * unitPrice;
        totalOrderCostIsk += itemCost;

        const isOre = input.classList.contains('craft-buyback-ore-check') || Boolean(input.dataset.targetMineralId);
        const targetMineralId = Number(input.dataset.targetMineralId) || (isOre ? 0 : typeId);

        if (targetMineralId > 0) {
            mineralCosts.set(targetMineralId, (mineralCosts.get(targetMineralId) || 0) + itemCost);
        }

        if (isOre) {
            totalOreUnits += qty;
            let mineralYields = {};
            try {
                if (input.dataset.mineralYields) {
                    mineralYields = JSON.parse(input.dataset.mineralYields);
                }
            } catch (e) {
                mineralYields = {};
            }
            const portionSize = Number(input.dataset.portionSize) || 100;
            if (Object.keys(mineralYields).length === 0 && targetMineralId > 0) {
                mineralYields[String(targetMineralId)] = Number(input.dataset.yieldPerPortion) || 1;
            }

            if (!oreTotalsByType.has(typeId)) {
                oreTotalsByType.set(typeId, {
                    quantity: qty,
                    portionSize: portionSize,
                    mineralYields: mineralYields,
                });
            } else {
                const existing = oreTotalsByType.get(typeId);
                existing.quantity += qty;
                if (Object.keys(existing.mineralYields).length === 0) {
                    existing.mineralYields = mineralYields;
                }
            }
        } else {
            directMineralTotals.set(typeId, (directMineralTotals.get(typeId) || 0) + qty);
        }
    });

    const mineralTotals = new Map();
    directMineralTotals.forEach((qty, minId) => {
        mineralTotals.set(minId, (mineralTotals.get(minId) || 0) + qty);
    });

    oreTotalsByType.forEach((oreData) => {
        const portions = Math.floor(oreData.quantity / (oreData.portionSize || 100));
        if (portions > 0 && oreData.mineralYields) {
            Object.entries(oreData.mineralYields).forEach(([mIdStr, yieldPerPortion]) => {
                const mId = Number(mIdStr) || 0;
                const yieldQty = portions * (Number(yieldPerPortion) || 0);
                if (mId > 0 && yieldQty > 0) {
                    mineralTotals.set(mId, (mineralTotals.get(mId) || 0) + yieldQty);
                }
            });
        }
    });

    document.querySelectorAll('.craft-buyback-tally').forEach((tallyEl) => {
        const mineralId = Number(tallyEl.dataset.tallyMineralId) || 0;
        const neededQty = Number(tallyEl.dataset.neededQty) || 0;
        const provided = mineralTotals.get(mineralId) || 0;
        const mineralCost = mineralCosts.get(mineralId) || 0;

        if (neededQty > 0) {
            const isFull = provided >= neededQty;
            const pct = Math.min(100, Math.round((provided / neededQty) * 100));
            const surplus = Math.max(0, provided - neededQty);
            if (provided > 0 || mineralCost > 0) {
                tallyEl.className = `craft-buyback-tally mt-1 ${isFull ? 'is-covered' : 'is-partial'}`;
                tallyEl.innerHTML = `
                    <div class="d-flex justify-content-between align-items-center gap-1">
                        <span><i class="fas fa-coins text-warning me-1"></i><strong>${escapeHtml(__('Estimated Cost'))}:</strong></span>
                        <span class="font-monospace fw-bold">${formatPrice(mineralCost)}</span>
                    </div>
                    <div class="d-flex justify-content-between align-items-center gap-1 small mt-1">
                        <span><i class="fas ${isFull ? 'fa-check-circle text-success' : 'fa-hourglass-half text-warning'} me-1"></i>${escapeHtml(__('Yield / Needed'))}:</span>
                        <span class="font-monospace fw-semibold">${formatInteger(provided)} / ${formatInteger(neededQty)} (${pct}%)</span>
                    </div>
                    ${surplus > 0 ? `
                    <div class="d-flex justify-content-between align-items-center gap-1 small text-info mt-1">
                        <span><i class="fas fa-layer-group me-1"></i>${escapeHtml(__('Surplus'))}:</span>
                        <span class="font-monospace fw-semibold">+${formatInteger(surplus)}</span>
                    </div>` : ''}
                `;
                tallyEl.classList.remove('d-none');
            } else {
                tallyEl.className = 'craft-buyback-tally mt-1 text-muted';
                tallyEl.innerHTML = `
                    <div class="d-flex justify-content-between align-items-center gap-1">
                        <span><i class="fas fa-coins text-muted me-1"></i><strong>${escapeHtml(__('Estimated Cost'))}:</strong></span>
                        <span class="font-monospace">0 ISK</span>
                    </div>
                    <div class="d-flex justify-content-between align-items-center gap-1 small mt-1">
                        <span><i class="fas fa-calculator me-1"></i>${escapeHtml(__('Yield / Needed'))}:</span>
                        <span class="font-monospace">0 / ${formatInteger(neededQty)}</span>
                    </div>
                `;
                tallyEl.classList.remove('d-none');
            }
        } else if (provided > 0 || mineralCost > 0) {
            tallyEl.className = 'craft-buyback-tally mt-1 is-covered';
            tallyEl.innerHTML = `
                <div class="d-flex justify-content-between align-items-center gap-1">
                    <span><i class="fas fa-coins text-warning me-1"></i><strong>${escapeHtml(__('Estimated Cost'))}:</strong></span>
                    <span class="font-monospace fw-bold">${formatPrice(mineralCost)}</span>
                </div>
                <div class="d-flex justify-content-between align-items-center gap-1 small mt-1">
                    <span><i class="fas fa-layer-group text-info me-1"></i>${escapeHtml(__('Surplus Yield'))}:</span>
                    <span class="font-monospace fw-semibold text-info">+${formatInteger(provided)}</span>
                </div>
            `;
            tallyEl.classList.remove('d-none');
        } else {
            tallyEl.innerHTML = '';
            tallyEl.className = 'craft-buyback-tally mt-1 d-none';
        }
    });

    const totalCheckedCount = checkedInputs.length;
    ['createBuybackOrderBtn', 'createNeededBuybackOrderBtn', 'createBuybackOrderStickyBtn'].forEach((btnId) => {
        const btn = document.getElementById(btnId);
        if (btn) {
            btn.disabled = totalCheckedCount === 0;
            btn.classList.toggle('disabled', totalCheckedCount === 0);
        }
    });

    const stickyBar = document.getElementById('craftBuybackStickyBar');
    if (stickyBar) {
        if (totalCheckedCount > 0) {
            stickyBar.classList.remove('d-none');
            const countEl = document.getElementById('stickyBuybackItemCount');
            const costEl = document.getElementById('stickyBuybackTotalCost');
            const oreEl = document.getElementById('stickyBuybackTotalOre');
            if (countEl) countEl.textContent = formatInteger(totalCheckedCount);
            if (costEl) costEl.textContent = formatPrice(totalOrderCostIsk);
            if (oreEl) oreEl.textContent = formatInteger(totalOreUnits);
        } else {
            stickyBar.classList.add('d-none');
        }
    }
}

function initializeBuybackOrderButtons() {
    ['createBuybackOrderBtn', 'createNeededBuybackOrderBtn', 'createBuybackOrderStickyBtn'].forEach((btnId) => {
        const btn = document.getElementById(btnId);
        if (btn && !btn.dataset.boundBuybackOrder) {
            btn.dataset.boundBuybackOrder = 'true';
            btn.addEventListener('click', function(e) {
                e.preventDefault();
                handleCreateBuybackOrder(this);
            });
        }
    });

    const clearBtn = document.getElementById('clearBuybackSelectionBtn');
    if (clearBtn && !clearBtn.dataset.boundClearBuyback) {
        clearBtn.dataset.boundClearBuyback = 'true';
        clearBtn.addEventListener('click', function(e) {
            e.preventDefault();
            document.querySelectorAll('.craft-buyback-order-check:checked').forEach((chk) => {
                chk.checked = false;
                const opt = chk.closest('.craft-buyback-option');
                if (opt) {
                    opt.classList.remove('is-selected');
                }
            });
            syncBuybackOreVisibilityAndExclusivity();
            updateBuybackRunningTallies();
        });
    }

    updateBuybackRunningTallies();
}

let buybackUniqueCounter = 0;

async function decorateNeededRowsWithBuyback(rows) {
    const tbody = document.querySelector('#needed-table tbody');
    const financialBody = document.getElementById('financialItemsBody');
    const statusEl = document.getElementById('neededBuybackStatus');
    if (!tbody && !financialBody) {
        return;
    }
    const neededTypeIds = (rows || []).map((row) => Number(row.typeId) || 0).filter((id) => id > 0);
    const financialTypeIds = Array.from(document.querySelectorAll('#financialItemsBody tr[data-type-id]'))
        .map((tr) => Number(tr.dataset.typeId) || 0)
        .filter((id) => id > 0);
    const typeIds = Array.from(new Set([...neededTypeIds, ...financialTypeIds]));
    if (typeIds.length === 0 && CRAFT_BUYBACK_STATE.orders.length === 0) {
        return;
    }
    const payload = await fetchBuybackAvailability(typeIds);
    if (!payload) {
        return;
    }
    const items = payload.items && typeof payload.items === 'object' ? payload.items : {};
    const oreSuggestionsMap = payload.ore_suggestions && typeof payload.ore_suggestions === 'object' ? payload.ore_suggestions : {};
    const targetBodies = [tbody, financialBody].filter(Boolean);

    const currentlyCheckedKeys = new Set();
    document.querySelectorAll('.craft-buyback-order-check:checked').forEach((input) => {
        const typeId = input.dataset.typeId || '0';
        const targetMineralId = input.dataset.targetMineralId || '';
        currentlyCheckedKeys.add(`${typeId}_${targetMineralId}`);
    });

    targetBodies.forEach((body) => {
        body.querySelectorAll('tr[data-type-id]').forEach((tr) => {
            const typeId = Number(tr.dataset.typeId) || 0;
            const slot = tr.querySelector('.craft-buyback-slot');
            if (!slot) {
                return;
            }

            const parts = [];
            const pending = getPendingBuybackQuantity(typeId);
            if (pending > 0) {
                parts.push(`<div class="mb-1"><span class="badge text-bg-secondary craft-buyback-pending" title="${escapeHtml(__('Ordered from buyback; not counted as owned until you receive it'))}"><i class="fas fa-hourglass-half me-1" aria-hidden="true"></i>${escapeHtml(__('Reserved (pending)'))}: ${formatInteger(pending)}</span></div>`);
            }

            const neededQty = getRowNeededQuantity(tr);
            const hasEnoughOwned = isCraftRowCoveredByOwned(tr);
            const item = payload.enabled ? items[String(typeId)] : null;
            const oreSuggestions = payload.enabled ? (oreSuggestionsMap[String(typeId)] || []) : [];
            const tableId = tr.closest('table')?.id || 'table';

            if (hasEnoughOwned) {
                if (slot.closest('.craft-buyback-cell')) {
                    parts.push(`<span class="craft-buyback-owned-dash text-muted" title="${escapeHtml(__('Available in buyback, but you already own enough'))}">—</span>`);
                }
            } else {
                let isFullStock = false;
                if (item && Number(item.available_quantity) > 0) {
                    const stockQty = Number(item.available_quantity) || 0;
                    const targetNeeded = neededQty > 0 ? neededQty : stockQty;
                    const orderQty = Math.max(1, Math.min(stockQty, targetNeeded));
                    const unitPrice = Number(item.unit_price) || 0;
                    isFullStock = stockQty >= targetNeeded;
                    buybackUniqueCounter++;
                    const checkId = `buybackCheck_${typeId}_${tableId}_${buybackUniqueCounter}`;
                    const key = `${typeId}_`;
                    const isChecked = currentlyCheckedKeys.has(key);
                    parts.push(`
                        <div class="craft-buyback-option mb-1${isChecked ? ' is-selected' : ''}${isFullStock ? ' is-full-stock' : ' is-partial-stock'}">
                            <div class="craft-buyback-desc ${isFullStock ? 'text-success' : 'text-danger'}">
                                <i class="fas ${isFullStock ? 'fa-check-circle' : 'fa-exclamation-circle'} me-1" aria-hidden="true"></i>${escapeHtml(__('Stock available'))}: <strong>${formatInteger(stockQty)} / ${formatInteger(targetNeeded)}</strong>
                            </div>
                            <label class="craft-buyback-check-row" for="${checkId}">
                                <input class="form-check-input craft-buyback-order-check" type="checkbox" id="${checkId}" data-type-id="${typeId}" data-type-name="${escapeHtml(item.type_name || '')}" data-quantity="${orderQty}" data-unit-price="${unitPrice}" data-location-id="${item.location_id || ''}" data-location-label="${escapeHtml(item.location_label || '')}"${isChecked ? ' checked' : ''}>
                                <span class="craft-buyback-check-label">
                                    ${escapeHtml(__('Add to order'))} (${formatInteger(orderQty)} ${escapeHtml(__('units'))})
                                </span>
                            </label>
                        </div>
                    `);
                }

                if (!isFullStock && oreSuggestions.length > 0) {
                    const mineralName = tr.querySelector('.craft-item-name, .craft-planner-item-name')?.textContent?.trim() || tr.getAttribute('data-type-name') || item?.type_name || __('this mineral');
                    const oreParts = [];
                    oreSuggestions.forEach((ore, idx) => {
                        const portionSize = ore.portion_size || 100;
                        const yieldPerPortion = ore.yield_per_portion || 1;
                        const neededMineralQty = neededQty > 0 ? neededQty : ore.estimated_mineral_in_stock;
                        const portionsNeeded = Math.ceil(neededMineralQty / yieldPerPortion);
                        const unitsNeeded = portionsNeeded * portionSize;
                        const oreUnitsToOrder = Math.max(portionSize, Math.min(ore.available_quantity, unitsNeeded));
                        const oreStockQty = ore.available_quantity;
                        const oreTypeName = ore.type_name;
                        const mineralYieldQty = ore.estimated_mineral_in_stock;
                        const isOreFullStock = mineralYieldQty >= neededMineralQty;
                        const estimatedYieldFromOrder = Math.floor((oreUnitsToOrder / portionSize) * yieldPerPortion);
                        const oreUnitPrice = Number(ore.unit_price) || 0;
                        const oreTotalVolume = Number(ore.total_volume_m3) || 0;
                        buybackUniqueCounter++;
                        const checkId = `buybackOreCheck_${ore.type_id}_${typeId}_${tableId}_${buybackUniqueCounter}_${idx}`;
                        const oreKey = `${ore.type_id}_${typeId}`;
                        const isChecked = currentlyCheckedKeys.has(oreKey);
                        const mineralYieldsJson = JSON.stringify(ore.mineral_yields || { [typeId]: yieldPerPortion });
                        const oreRefineRateBadge = ore.refine_rate_percent
                            ? `<span class="badge bg-secondary-subtle text-body-secondary border ms-1" title="${escapeHtml(__('Effective refine rate for this ore'))}">${Number(ore.refine_rate_percent).toFixed(1)}% ${escapeHtml(__('refine'))}</span>`
                            : '';
                        oreParts.push(`
                            <div class="craft-buyback-option craft-buyback-ore-option mb-1${isChecked ? ' is-selected' : ''}${isOreFullStock ? ' is-full-stock' : ' is-partial-stock'}">
                                <div class="craft-buyback-desc ${isOreFullStock ? 'text-success' : 'text-danger'}">
                                    <i class="fas ${isOreFullStock ? 'fa-check-circle' : 'fa-exclamation-circle'} me-1" aria-hidden="true"></i>${escapeHtml(__('Stock available'))}: <strong>${formatInteger(mineralYieldQty)} / ${formatInteger(neededMineralQty)} ${escapeHtml(mineralName)}</strong>
                                    <div class="small text-muted font-monospace mt-1">${escapeHtml(oreTypeName)}: ${formatInteger(oreStockQty)} ${escapeHtml(__('in stock'))} &rarr; ${escapeHtml(__('yields'))} ${formatInteger(mineralYieldQty)} ${escapeHtml(mineralName)}${oreRefineRateBadge}</div>
                                </div>
                                <label class="craft-buyback-check-row" for="${checkId}">
                                    <input class="form-check-input craft-buyback-order-check craft-buyback-ore-check" type="checkbox" id="${checkId}" data-type-id="${ore.type_id}" data-type-name="${escapeHtml(ore.type_name || '')}" data-quantity="${oreUnitsToOrder}" data-unit-price="${oreUnitPrice}" data-volume="${oreTotalVolume}" data-portion-size="${portionSize}" data-yield-per-portion="${yieldPerPortion}" data-mineral-yields="${escapeHtml(mineralYieldsJson)}" data-target-mineral-id="${typeId}" data-location-id="${ore.location_id || ''}" data-location-label="${escapeHtml(ore.location_label || '')}"${isChecked ? ' checked' : ''}>
                                    <span class="craft-buyback-check-label">
                                        ${escapeHtml(__('Add ore to order'))} (${formatInteger(oreUnitsToOrder)} ${escapeHtml(__('units'))} &rarr; ${formatInteger(estimatedYieldFromOrder)} ${escapeHtml(mineralName)})
                                    </span>
                                </label>
                            </div>
                        `);
                    });

                    if (oreParts.length > 0) {
                        const toolbarHtml = `
                            <div class="craft-buyback-ores-toolbar d-flex justify-content-between align-items-center">
                                <span class="text-xs fw-semibold text-body-secondary"><i class="fas fa-cubes me-1"></i>${escapeHtml(__('Ore options'))}</span>
                                <div class="d-flex align-items-center gap-1">
                                    <button type="button" class="btn btn-outline-secondary btn-xs craft-buyback-check-all-btn" title="${escapeHtml(__('Check all available ores for this mineral'))}">${escapeHtml(__('Check all'))}</button>
                                    <button type="button" class="btn btn-outline-secondary btn-xs craft-buyback-uncheck-all-btn" title="${escapeHtml(__('Uncheck all ores for this mineral'))}">${escapeHtml(__('Uncheck all'))}</button>
                                </div>
                            </div>
                        `;
                        parts.push(toolbarHtml + oreParts.join(''));
                    }
                }
            }

            if (parts.length > 0) {
                const optionsHtml = `<div class="craft-buyback-options-container">${parts.join('')}</div>`;
                const tallyHtml = `<div class="craft-buyback-tally mt-1 d-none" data-tally-mineral-id="${typeId}" data-needed-qty="${neededQty}"></div>`;
                slot.innerHTML = optionsHtml + tallyHtml;
                slot.removeAttribute('title');

                slot.querySelectorAll('.craft-buyback-check-all-btn').forEach((btn) => {
                    btn.addEventListener('click', function(e) {
                        e.preventDefault();
                        e.stopPropagation();
                        const slotEl = this.closest('.craft-buyback-slot');
                        if (!slotEl) return;
                        const visibleOreOptions = slotEl.querySelectorAll('.craft-buyback-ore-option:not(.d-none)');
                        visibleOreOptions.forEach((opt) => {
                            const chk = opt.querySelector('.craft-buyback-ore-check');
                            if (chk && !chk.checked) {
                                chk.checked = true;
                                opt.classList.add('is-selected');
                            }
                        });
                        syncBuybackOreVisibilityAndExclusivity();
                        updateBuybackRunningTallies();
                    });
                });

                slot.querySelectorAll('.craft-buyback-uncheck-all-btn').forEach((btn) => {
                    btn.addEventListener('click', function(e) {
                        e.preventDefault();
                        e.stopPropagation();
                        const slotEl = this.closest('.craft-buyback-slot');
                        if (!slotEl) return;
                        const oreOptions = slotEl.querySelectorAll('.craft-buyback-ore-option');
                        oreOptions.forEach((opt) => {
                            const chk = opt.querySelector('.craft-buyback-ore-check');
                            if (chk && chk.checked) {
                                chk.checked = false;
                                opt.classList.remove('is-selected');
                            }
                        });
                        syncBuybackOreVisibilityAndExclusivity();
                        updateBuybackRunningTallies();
                    });
                });

                slot.querySelectorAll('.craft-buyback-order-check').forEach((chk) => {
                    chk.addEventListener('change', function() {
                        const opt = this.closest('.craft-buyback-option');
                        if (opt) {
                            opt.classList.toggle('is-selected', this.checked);
                        }
                        syncBuybackOreVisibilityAndExclusivity();
                        updateBuybackRunningTallies();
                    });
                });
            } else if (slot.closest('.craft-buyback-cell')) {
                slot.innerHTML = `<span class="text-muted" title="${escapeHtml(__('Not currently stocked in Material Exchange'))}">—</span>`;
                slot.removeAttribute('title');
            } else {
                slot.innerHTML = '';
                slot.removeAttribute('title');
            }
        });
    });

    initializeBuybackOrderButtons();
    syncBuybackOreVisibilityAndExclusivity();
    updateBuybackRunningTallies();

    if (statusEl) {
        const lines = [];
        if (CRAFT_BUYBACK_STATE.lastCreatedMessage) {
            lines.push(CRAFT_BUYBACK_STATE.lastCreatedMessage);
        }
        if (payload.enabled && Object.keys(items).length > 0) {
            lines.push(`${__('Buyback stock checked')}${payload.last_stock_sync ? ` (${__('synced')} ${formatIsoDateTime(payload.last_stock_sync)})` : ''}.`);
        }
        const delivered = CRAFT_BUYBACK_STATE.orders.filter((entry) => entry.progress === 'delivered');
        if (delivered.length > 0) {
            lines.push(__('Some buyback orders are complete. Refresh your materials source to count them as owned.'));
        }
        statusEl.textContent = lines.join(' ');
        statusEl.classList.toggle('d-none', lines.length === 0);
    }
}

function newBuybackClientRequestId() {
    if (window.crypto && typeof window.crypto.randomUUID === 'function') {
        return window.crypto.randomUUID().replace(/[^A-Za-z0-9_-]/g, '');
    }
    return `${Date.now()}${Math.random().toString(36).slice(2, 12)}`;
}

function openBuybackOrderModal(typeId, targetMineralTypeId = 0) {
    const payload = CRAFT_BUYBACK_STATE.availability;
    const item = payload && payload.items ? payload.items[String(typeId)] : null;
    const modalEl = document.getElementById('buybackOrderModal');
    if (!item || !modalEl || !window.bootstrap) {
        return;
    }
    const neededRow = (CRAFT_COMPUTED_NEEDED_ROWS || []).find((row) => row.typeId === Number(typeId));
    let suggested = Math.max(1, Math.min(item.available_quantity, Math.ceil(Number(neededRow?.quantity) || 1)));
    if (!neededRow && payload.ore_suggestions) {
        let mineralIdsToSearch = [];
        if (targetMineralTypeId && payload.ore_suggestions[String(targetMineralTypeId)]) {
            mineralIdsToSearch.push(String(targetMineralTypeId));
        } else {
            mineralIdsToSearch = Object.keys(payload.ore_suggestions || {});
        }
        for (const mineralId of mineralIdsToSearch) {
            const suggestions = payload.ore_suggestions[mineralId] || [];
            const match = suggestions.find((s) => s.type_id === Number(typeId));
            if (match && match.yield_per_portion > 0) {
                const mineralNeeded = (CRAFT_COMPUTED_NEEDED_ROWS || []).find((r) => r.typeId === Number(mineralId));
                if (mineralNeeded && mineralNeeded.quantity > 0) {
                    const portionsNeeded = Math.ceil(mineralNeeded.quantity / match.yield_per_portion);
                    const unitsNeeded = portionsNeeded * (match.portion_size || 100);
                    suggested = Math.max(1, Math.min(item.available_quantity, unitsNeeded));
                    break;
                }
            }
        }
    }
    modalEl.dataset.typeId = String(typeId);
    modalEl.dataset.clientRequestId = newBuybackClientRequestId();
    modalEl.querySelector('[data-buyback-field="item"]').textContent = item.type_name || String(typeId);
    modalEl.querySelector('[data-buyback-field="price"]').textContent = formatPrice(Number(item.unit_price) || 0);
    modalEl.querySelector('[data-buyback-field="source"]').textContent = item.price_source === 'buyback_override'
        ? __('Hub price override')
        : __('Hub market price');
    modalEl.querySelector('[data-buyback-field="available"]').textContent = formatInteger(item.available_quantity);
    modalEl.querySelector('[data-buyback-field="location"]').textContent = item.location_label || __('Hub buy location');
    const qtyInput = modalEl.querySelector('#buybackOrderQuantity');
    qtyInput.max = String(item.available_quantity);
    qtyInput.value = String(suggested);
    const recipientSelect = modalEl.querySelector('#buybackOrderRecipient');
    recipientSelect.innerHTML = `<option value="">${escapeHtml(__('Choose a character'))}</option>`
        + (payload.recipients || []).map((row) => `<option value="${Number(row.id) || 0}">${escapeHtml(row.name)}</option>`).join('');
    modalEl.querySelector('#buybackOrderConfirm').checked = false;
    const errorEl = modalEl.querySelector('[data-buyback-field="error"]');
    errorEl.textContent = '';
    errorEl.classList.add('d-none');
    updateBuybackOrderTotal();
    bootstrap.Modal.getOrCreateInstance(modalEl).show();
}

function updateBuybackOrderTotal() {
    const modalEl = document.getElementById('buybackOrderModal');
    const item = CRAFT_BUYBACK_STATE.availability?.items?.[String(modalEl?.dataset.typeId || '')];
    if (!modalEl || !item) {
        return;
    }
    const qty = Math.max(0, Math.floor(Number(modalEl.querySelector('#buybackOrderQuantity').value) || 0));
    modalEl.querySelector('[data-buyback-field="total"]').textContent = formatPrice(qty * (Number(item.unit_price) || 0));
    const recipient = modalEl.querySelector('#buybackOrderRecipient').value;
    const confirmed = modalEl.querySelector('#buybackOrderConfirm').checked;
    modalEl.querySelector('#buybackOrderSubmit').disabled = !(qty > 0 && qty <= item.available_quantity && recipient && confirmed);
}

const BUYBACK_ERROR_MESSAGES = {
    price_changed: 'The buyback price changed since it was shown. The new price is loaded; review and confirm again.',
    insufficient_stock: 'Not enough unreserved stock is left for this quantity.',
    stale_row: 'Buyback stock changed. Availability has been reloaded; try again.',
    duplicate_submission: 'This order is already being submitted.',
    buyback_disabled: 'Buyback is currently disabled.',
    buy_orders_disabled: 'Buy orders are currently disabled for this hub.',
    invalid_recipient: 'Choose one of your validated characters as the recipient.',
};

async function submitBuybackOrder() {
    const modalEl = document.getElementById('buybackOrderModal');
    const typeId = Number(modalEl?.dataset.typeId || 0);
    const item = CRAFT_BUYBACK_STATE.availability?.items?.[String(typeId)];
    const endpoint = String(window.BLUEPRINT_DATA?.urls?.buyback_order || '').trim();
    if (!modalEl || !item || !endpoint) {
        return;
    }
    const submitBtn = modalEl.querySelector('#buybackOrderSubmit');
    const errorEl = modalEl.querySelector('[data-buyback-field="error"]');
    const quantity = Math.floor(Number(modalEl.querySelector('#buybackOrderQuantity').value) || 0);
    submitBtn.disabled = true;
    errorEl.classList.add('d-none');
    let response = null;
    let body = {};
    try {
        response = await fetch(endpoint, {
            method: 'POST',
            credentials: 'same-origin',
            headers: {
                'Content-Type': 'application/json',
                'X-CSRFToken': getCookie('csrftoken'),
                'X-Requested-With': 'XMLHttpRequest',
            },
            body: JSON.stringify({
                type_id: typeId,
                quantity,
                row_index: item.row_index,
                expected_unit_price: item.unit_price,
                recipient_character_id: Number(modalEl.querySelector('#buybackOrderRecipient').value) || 0,
                client_request_id: modalEl.dataset.clientRequestId,
            }),
        });
        body = await response.json().catch(() => ({}));
    } catch (error) {
        body = { message: __('Network error. Your order was not confirmed; check My Orders before retrying.') };
    }
    if (response && response.ok && body.success && body.order) {
        const order = body.order;
        if (!CRAFT_BUYBACK_STATE.orders.some((entry) => entry.order_id === Number(order.id))) {
            CRAFT_BUYBACK_STATE.orders.push({
                order_id: Number(order.id),
                type_id: typeId,
                quantity,
                reference: order.reference,
                progress: order.progress,
                status_label: order.status_label,
                detail_url: order.detail_url,
            });
            CRAFT_BUYBACK_STATE.orders = normalizeBuybackOrders(CRAFT_BUYBACK_STATE.orders);
            saveBuybackOrders();
        }
        bootstrap.Modal.getOrCreateInstance(modalEl).hide();
        CRAFT_BUYBACK_STATE.fetchedAtMs = 0;
        commitSingleBuybackPurchase({
            typeId,
            typeName: item.type_name || `Type ${typeId}`,
            quantity,
            unitPrice: Number(item.unit_price) || 0,
        });
        applyCommittedBuybackToSimulation();
        if (typeof recalcFinancials === 'function') recalcFinancials();
        if (typeof scheduleImportFeesRecalculation === 'function') scheduleImportFeesRecalculation({ syncActual: false });
        computeNeededPurchases();
        if (typeof updateMineralConversionActionButtons === 'function') updateMineralConversionActionButtons();
        if (typeof scheduleCraftUiStateSave === 'function') scheduleCraftUiStateSave();
        CRAFT_BUYBACK_STATE.lastCreatedMessage = `${__('Buyback order created')}: ${order.reference} (${order.status_label}). ${__('It shows as reserved until the order workflow completes.')}`;
        return;
    }
    if (response && response.status === 401 && body.redirect) {
        window.location.href = body.redirect;
        return;
    }
    const code = String(body.error || '');
    errorEl.textContent = BUYBACK_ERROR_MESSAGES[code] ? __(BUYBACK_ERROR_MESSAGES[code]) : String(body.message || __('The order could not be created.'));
    errorEl.classList.remove('d-none');
    // A refusal is final for this attempt; a fresh key lets the user retry.
    modalEl.dataset.clientRequestId = newBuybackClientRequestId();
    if (['price_changed', 'insufficient_stock', 'stale_row'].includes(code)) {
        const refreshed = await fetchBuybackAvailability(
            (CRAFT_COMPUTED_NEEDED_ROWS || []).map((row) => row.typeId),
            { force: true }
        );
        const freshItem = refreshed?.items?.[String(typeId)];
        if (freshItem) {
            modalEl.querySelector('[data-buyback-field="price"]').textContent = formatPrice(Number(freshItem.unit_price) || 0);
            modalEl.querySelector('[data-buyback-field="available"]').textContent = formatInteger(freshItem.available_quantity);
            modalEl.querySelector('#buybackOrderQuantity').max = String(freshItem.available_quantity);
            modalEl.querySelector('#buybackOrderConfirm').checked = false;
        } else {
            errorEl.textContent = __('This item is no longer available in buyback.');
        }
    }
    updateBuybackOrderTotal();
}

function initializeBuybackOrders() {
    loadBuybackOrdersFromStorage();
    loadCommittedBuybackFromStorage();
    initializeBuybackOrderButtons();
    applyCommittedBuybackToSimulation();
    // Click-triggered popovers do not close on Escape by themselves; keyboard
    // users need a way out that returns focus to the badge.
    document.addEventListener('keydown', (event) => {
        if (event.key !== 'Escape' || !window.bootstrap || !bootstrap.Popover) {
            return;
        }
        document.querySelectorAll('.craft-buyback-badge[aria-describedby], .craft-buyback-owned-dash[aria-describedby], .craft-buyback-ore-badge[aria-describedby]').forEach((badge) => {
            const popover = bootstrap.Popover.getInstance(badge);
            if (popover) {
                popover.hide();
                badge.focus();
            }
        });
    });
    document.addEventListener('click', (event) => {
        const opener = event.target.closest('[data-buyback-open-modal]');
        if (!opener) {
            return;
        }
        const typeId = Number(opener.getAttribute('data-buyback-open-modal')) || 0;
        const targetMineralTypeId = Number(opener.getAttribute('data-target-mineral-type-id')) || 0;
        document.querySelectorAll('.craft-buyback-badge, .craft-buyback-owned-dash, .craft-buyback-ore-badge').forEach((badge) => {
            const popover = window.bootstrap && bootstrap.Popover ? bootstrap.Popover.getInstance(badge) : null;
            if (popover) {
                popover.hide();
            }
        });
        openBuybackOrderModal(typeId, targetMineralTypeId);
    });
    const modalEl = document.getElementById('buybackOrderModal');
    if (modalEl) {
        ['input', 'change'].forEach((eventName) => modalEl.addEventListener(eventName, updateBuybackOrderTotal));
        const submitBtn = modalEl.querySelector('#buybackOrderSubmit');
        if (submitBtn) {
            submitBtn.addEventListener('click', submitBuybackOrder);
        }
    }
}

document.addEventListener('DOMContentLoaded', initializeBuybackOrders);

/**
 * Set configuration values from Django template
 * @param {string} fuzzworkUrl - URL for Fuzzwork API
 * @param {string} productTypeId - Product type ID
 */
function setCraftBPConfig(fuzzworkUrl, productTypeId) {
    CRAFT_BP.fuzzworkUrl = fuzzworkUrl;
    CRAFT_BP.productTypeId = productTypeId;
}

window.updateMaterialsTabFromState = updateMaterialsTabFromState;
window.updateBuildTabFromState = updateBuildTabFromState;
window.updateFinancialTabFromState = updateFinancialTabFromState;
window.updateNeededTabFromState = updateNeededTabFromState;
window.getIndustryFeeConfigFromDom = getIndustryFeeConfigFromDom;

try {
    document.addEventListener('DOMContentLoaded', () => {
        const buildTabBtn = document.querySelector('#build-tab-btn');
        if (buildTabBtn) {
            buildTabBtn.addEventListener('shown.bs.tab', () => {
                updateBuildTabFromState();
            });
        }

        // Initialize mineral conversion functionality
        initMineralConversion();
    });
} catch (e) {
    // ignore
}

// ==================== MINERAL TO COMPRESSED ORE CONVERSION ====================

// Common mineral type IDs from EVE Online
const MINERAL_TYPE_IDS = [
    34,    // Tritanium
    35,    // Pyerite
    36,    // Mexallon
    37,    // Isogen
    38,    // Nocxium
    39,    // Zydrine
    40,    // Megacyte
    11399, // Morphite
];

const MINERAL_NAMES = {
    34: 'Tritanium',
    35: 'Pyerite',
    36: 'Mexallon',
    37: 'Isogen',
    38: 'Nocxium',
    39: 'Zydrine',
    40: 'Megacyte',
    11399: 'Morphite',
};

let conversionResultData = null;
let appliedMineralConversionState = null;

function initMineralConversion() {
    fetchReprocessorProfiles();

    const buyRefineRate = document.getElementById('buyRefineRate');
    const modalRefineRate = document.getElementById('refineRate');
    const buyReprocessorSelect = document.getElementById('buyReprocessorSelect');
    const modalReprocessorSelect = document.getElementById('oreReprocessorSelect');
    const convertBtn = document.getElementById('convertMineralsToOreBtn');
    const resetBtn = document.getElementById('resetCompressedOresBtn');
    const calculateBtn = document.getElementById('calculateOresBtn');
    const copyBtn = document.getElementById('copyOresBtn');
    const applyBtn = document.getElementById('applyOresBtn');

    if (buyReprocessorSelect) {
        buyReprocessorSelect.addEventListener('change', function() {
            setReprocessorProfileSelection(this.value, { triggerUpdate: true });
        });
    }
    if (modalReprocessorSelect) {
        modalReprocessorSelect.addEventListener('change', function() {
            setReprocessorProfileSelection(this.value, { triggerUpdate: true });
        });
    }

    const initialRefineRate = getRefineRateValue();
    if (buyRefineRate) {
        buyRefineRate.value = String(initialRefineRate);
        buyRefineRate.addEventListener('input', function() {
            setRefineRateValue(this.value, { syncInputs: true, triggerUpdate: true });
        });
        buyRefineRate.addEventListener('change', function() {
            setRefineRateValue(this.value, { syncInputs: true, triggerUpdate: true });
        });
    }
    if (modalRefineRate) {
        modalRefineRate.value = String(initialRefineRate);
        modalRefineRate.addEventListener('input', function() {
            setRefineRateValue(this.value, { syncInputs: true, triggerUpdate: true });
        });
        modalRefineRate.addEventListener('change', function() {
            setRefineRateValue(this.value, { syncInputs: true, triggerUpdate: true });
        });
    }

    initializeBuybackOrderButtons();

    if (!convertBtn || !resetBtn || !calculateBtn || !copyBtn || !applyBtn) return;

    // Check for minerals on initial load
    updateMineralConversionActionButtons();

    // Re-check when financial table is updated (when materials change)
    const observer = new MutationObserver(() => {
        updateMineralConversionActionButtons();
    });

    const financialBody = document.getElementById('financialItemsBody');
    if (financialBody) {
        observer.observe(financialBody, { childList: true, subtree: true });
    }

    // Button click handlers
    convertBtn.addEventListener('click', openMineralConversionModal);
    resetBtn.addEventListener('click', resetCompressedOresToMinerals);
    calculateBtn.addEventListener('click', calculateCompressedOres);
    copyBtn.addEventListener('click', copyCompressedOresToClipboard);
    applyBtn.addEventListener('click', applyCompressedOres);
}

function hasAppliedMineralConversion() {
    return Boolean(getActiveMineralConversionState());
}

function getDerivedCompressedOreRowKeys() {
    const rowKeys = [];

    if (Array.isArray(conversionResultData?.compressed_ores) && conversionResultData.compressed_ores.length > 0) {
        conversionResultData.compressed_ores.forEach((ore) => {
            const typeId = Number(ore?.type_id) || 0;
            if (typeId > 0) {
                rowKeys.push(`manual-material:${typeId}`);
            }
        });
    }

    document.querySelectorAll('#financialItemsBody tr[data-row-key][data-type-id]').forEach((row) => {
        const rowKey = String(row.getAttribute('data-row-key') || '').trim();
        if (!rowKey || !rowKey.startsWith('manual-material:')) {
            return;
        }
        const typeName = String(row.querySelector('.craft-planner-item-name')?.textContent || '').trim();
        if (!/^compressed\b/i.test(typeName)) {
            return;
        }
        rowKeys.push(rowKey);
    });

    return Array.from(new Set(rowKeys));
}

function deriveMineralConversionStateFromPlanner() {
    const mineralTypeIds = Array.from(CRAFT_MANUAL_FINANCIAL_STATE.excludedTypeIds.values())
        .map((typeId) => Number(typeId) || 0)
        .filter((typeId) => MINERAL_TYPE_IDS.includes(typeId));
    const oreRowKeys = getDerivedCompressedOreRowKeys();

    if (mineralTypeIds.length === 0 || oreRowKeys.length === 0) {
        return null;
    }

    return {
        mineralTypeIds: Array.from(new Set(mineralTypeIds)),
        previouslyExcludedMineralTypeIds: [],
        oreSnapshots: [],
        oreRowKeys,
    };
}

function getActiveMineralConversionState() {
    if (
        appliedMineralConversionState
        && Array.isArray(appliedMineralConversionState.mineralTypeIds)
        && appliedMineralConversionState.mineralTypeIds.length > 0
    ) {
        return appliedMineralConversionState;
    }
    return deriveMineralConversionStateFromPlanner();
}

function updateMineralConversionActionButtons() {
    const convertBtn = document.getElementById('convertMineralsToOreBtn');
    const resetBtn = document.getElementById('resetCompressedOresBtn');
    if (!convertBtn || !resetBtn) return;

    const minerals = getMineralsFromFinancialTable();
    convertBtn.style.display = minerals.length > 0 ? '' : 'none';
    resetBtn.style.display = hasAppliedMineralConversion() ? '' : 'none';
}

function getMineralsFromFinancialTable() {
    const minerals = [];
    const financialBody = document.getElementById('financialItemsBody');
    if (!financialBody) return minerals;

    const rows = financialBody.querySelectorAll('tr[data-type-id]');
    rows.forEach(row => {
        const typeId = parseInt(row.getAttribute('data-type-id'), 10);
        const qtyElement = row.querySelector('[data-qty]');

        if (MINERAL_TYPE_IDS.includes(typeId) && qtyElement) {
            const rawQuantity = parseInt(
                qtyElement.getAttribute('data-qty')
                || qtyElement.dataset?.qty
                || '0',
                10
            );
            const committed = CRAFT_BUYBACK_STATE.committedPurchases?.[String(typeId)];
            const boughtQty = committed ? (Number(committed.quantity) || 0) : 0;
            const remainingQuantity = Math.max(0, rawQuantity - boughtQty);

            if (remainingQuantity > 0) {
                // Get type name from the row
                const nameElement = row.querySelector('.craft-planner-item-name');
                const typeName = nameElement ? nameElement.textContent.trim() : (MINERAL_NAMES[typeId] || `Type ${typeId}`);

                minerals.push({ type_id: typeId, type_name: typeName, quantity: remainingQuantity });
            }
        }
    });

    return minerals;
}

function getMineralsBuyCostFromFinancialTable(minerals = null) {
    const mineralRows = Array.isArray(minerals) ? minerals : getMineralsFromFinancialTable();
    const api = window.SimulationAPI;

    return mineralRows.reduce((total, mineral) => {
        const typeId = Number(mineral.type_id) || 0;
        const quantity = Number(mineral.quantity) || 0;
        if (!typeId || quantity <= 0) return total;

        let unitPrice = 0;
        if (api && typeof api.getPrice === 'function') {
            const unit = api.getPrice(typeId, 'buy');
            unitPrice = unit && typeof unit.value === 'number' ? unit.value : 0;
        }

        if (unitPrice <= 0) {
            const row = document.querySelector(`#financialItemsBody tr[data-type-id="${typeId}"]`);
            const realInput = row ? row.querySelector('.real-price') : null;
            const fuzzInput = row ? row.querySelector('.fuzzwork-price') : null;
            unitPrice = getCraftPriceInputValue(realInput) || getCraftPriceInputValue(fuzzInput);
        }

        return total + (Math.max(0, unitPrice) * quantity);
    }, 0);
}

function openMineralConversionModal() {
    if (window.bootstrap && bootstrap.Popover) {
        document.querySelectorAll('.craft-buyback-badge, .craft-buyback-owned-dash, .craft-buyback-ore-badge').forEach((badge) => {
            const popover = bootstrap.Popover.getInstance(badge);
            if (popover) {
                popover.hide();
            }
        });
    }
    const minerals = getMineralsFromFinancialTable();
    if (minerals.length === 0) {
        alert('No minerals found in the purchase planner.');
        return;
    }

    // Populate minerals list in modal
    const mineralsListContent = document.getElementById('mineralsListContent');
    if (mineralsListContent) {
        mineralsListContent.innerHTML = minerals.map(m =>
            `<div>${m.type_name}: ${m.quantity.toLocaleString()}</div>`
        ).join('');
    }

    // Reset modal state
    document.getElementById('conversionResults').style.display = 'none';
    document.getElementById('conversionError').style.display = 'none';
    document.getElementById('conversionLoading').style.display = 'none';
    document.getElementById('calculateOresBtn').style.display = '';
    document.getElementById('copyOresBtn').style.display = 'none';
    document.getElementById('copyOresBtn').textContent = 'Copy Ores';
    document.getElementById('applyOresBtn').style.display = 'none';
    conversionResultData = null;
    scheduleCraftUiStateSave();

    // Show modal
    const modalSelect = document.getElementById('oreReprocessorSelect');
    if (modalSelect) {
        modalSelect.value = CRAFT_REPROCESSOR_STATE.selectedProfileId !== null ? String(CRAFT_REPROCESSOR_STATE.selectedProfileId) : '';
    }
    const modal = bootstrap.Modal.getOrCreateInstance(document.getElementById('convertMineralsModal'));
    modal.show();
}

function calculateCompressedOres() {
    const refineRate = parseFloat(document.getElementById('refineRate').value);

    if (isNaN(refineRate) || refineRate < 0 || refineRate > 100) {
        showConversionError('Please enter a valid refine rate between 0 and 100.');
        return;
    }

    const optimizationStrategy = document.getElementById('oreOptimizationStrategy')?.value || 'cost';
    const facilityTax = parseFloat(document.getElementById('oreFacilityTax')?.value || '0') || 0;
    const reclaimByproducts = Boolean(document.getElementById('oreReclaimByproducts')?.checked);

    const minerals = getMineralsFromFinancialTable();
    if (minerals.length === 0) {
        showConversionError('No minerals found to convert.');
        return;
    }

    const mineralPrices = {};
    minerals.forEach(m => {
        const typeId = m.type_id;
        const row = document.querySelector(`#financialItemsBody tr[data-type-id="${typeId}"]`);
        const realInput = row ? row.querySelector('.real-price') : null;
        const fuzzInput = row ? row.querySelector('.fuzzwork-price') : null;
        const price = getCraftPriceInputValue(realInput) || getCraftPriceInputValue(fuzzInput) || 0;
        if (price > 0) {
            mineralPrices[typeId] = price;
        }
    });

    // Show loading
    document.getElementById('conversionResults').style.display = 'none';
    document.getElementById('conversionError').style.display = 'none';
    document.getElementById('conversionLoading').style.display = 'block';
    document.getElementById('calculateOresBtn').disabled = true;

    const reprocessorProfileId = getSelectedReprocessorProfileId();

    fetch('/indy_hub/api/convert-minerals-to-ore/', {
        method: 'POST',
        headers: {
            'Content-Type': 'application/json',
            'X-CSRFToken': getCookie('csrftoken'),
        },
        body: JSON.stringify({
            minerals: minerals,
            refine_rate: refineRate,
            optimization_strategy: optimizationStrategy,
            facility_tax_percent: facilityTax,
            reclaim_byproducts: reclaimByproducts,
            mineral_prices: mineralPrices,
            reprocessor_profile_id: reprocessorProfileId,
        }),
    })
    .then(response => {
        if (!response.ok) {
            throw new Error(`HTTP error ${response.status}`);
        }
        return response.json();
    })
    .then(data => {
        document.getElementById('conversionLoading').style.display = 'none';
        document.getElementById('calculateOresBtn').disabled = false;

        if (data.error) {
            showConversionError(data.error);
            return;
        }

        // Store result for later application
        conversionResultData = data;
        scheduleCraftUiStateSave();

        // Display results
        displayConversionResults(data);
    })
    .catch(error => {
        document.getElementById('conversionLoading').style.display = 'none';
        document.getElementById('calculateOresBtn').disabled = false;
        showConversionError('Failed to calculate compressed ores: ' + error.message);
    });
}

function displayConversionResults(data) {
    const oresListContent = document.getElementById('oresListContent');
    const mineralsCostElement = document.getElementById('mineralsCost');
    const priceDifferenceElement = document.getElementById('priceDifference');
    const excessMineralsDiv = document.getElementById('excessMineralsDiv');
    const excessMineralsList = document.getElementById('excessMineralsList');

    // Logistics elements
    const rawMineralsVolumeEl = document.getElementById('rawMineralsVolume');
    const compressedOreVolumeEl = document.getElementById('compressedOreVolume');
    const volumeSavedEl = document.getElementById('volumeSaved');
    const logisticsSavingsBadgeEl = document.getElementById('logisticsSavingsBadge');

    // Financial breakdown elements
    const oresGrossCostEl = document.getElementById('oresGrossCost');
    const facilityTaxAmountEl = document.getElementById('facilityTaxAmount');
    const reprocessorFeeRow = document.getElementById('reprocessorFeeRow');
    const reprocessorFeeAmountEl = document.getElementById('reprocessorFeeAmount');
    const byproductValueRow = document.getElementById('byproductValueRow');
    const byproductValueAmountEl = document.getElementById('byproductValueAmount');
    const netEffectiveCostEl = document.getElementById('netEffectiveCost');

    const logistics = data.logistics || {};
    const rawVol = Number(logistics.raw_minerals_volume_m3) || 0;
    const compVol = Number(logistics.compressed_ore_volume_m3) || 0;
    const savedVol = Number(logistics.volume_saved_m3) || 0;
    const redPct = Number(logistics.volume_reduction_percent) || 0;

    if (rawMineralsVolumeEl) rawMineralsVolumeEl.textContent = `${rawVol.toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2})} m³`;
    if (compressedOreVolumeEl) compressedOreVolumeEl.textContent = `${compVol.toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2})} m³`;
    if (volumeSavedEl) volumeSavedEl.textContent = `${savedVol.toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2})} m³ (${redPct.toFixed(1)}%)`;
    if (logisticsSavingsBadgeEl) {
        logisticsSavingsBadgeEl.textContent = redPct > 0 ? `-${redPct.toFixed(1)}% freight volume` : '';
        logisticsSavingsBadgeEl.style.display = redPct > 0 ? '' : 'none';
    }

    const oresCost = Number(data.ores_cost ?? data.total_cost) || 0;
    const facilityTax = Number(data.facility_tax) || 0;
    const repFee = Number(data.reprocessor_fee) || 0;
    const byproductVal = Number(data.excess_minerals_value) || 0;
    const netCost = Number(data.net_effective_cost ?? (oresCost + facilityTax + repFee)) || 0;
    const mineralsCost = getMineralsBuyCostFromFinancialTable();
    const priceDifference = netCost - mineralsCost;

    if (oresGrossCostEl) oresGrossCostEl.textContent = formatPrice(oresCost);
    if (facilityTaxAmountEl) facilityTaxAmountEl.textContent = formatPrice(facilityTax);
    if (reprocessorFeeRow && reprocessorFeeAmountEl) {
        if (repFee > 0) {
            reprocessorFeeRow.style.display = 'flex';
            reprocessorFeeAmountEl.textContent = formatPrice(repFee);
        } else {
            reprocessorFeeRow.style.display = 'none';
        }
    }
    if (byproductValueRow && byproductValueAmountEl) {
        if (byproductVal > 0) {
            byproductValueRow.style.display = 'flex';
            byproductValueAmountEl.textContent = `-${formatPrice(byproductVal)}`;
        } else {
            byproductValueRow.style.display = 'none';
        }
    }
    if (netEffectiveCostEl) netEffectiveCostEl.textContent = formatPrice(netCost);
    if (mineralsCostElement) mineralsCostElement.textContent = formatPrice(mineralsCost);
    if (priceDifferenceElement) {
        priceDifferenceElement.textContent = `${priceDifference >= 0 ? '+' : '-'}${formatPrice(Math.abs(priceDifference))}`;
        priceDifferenceElement.classList.remove('text-danger', 'text-success');
        priceDifferenceElement.classList.add(priceDifference > 0 ? 'text-danger' : 'text-success');
    }

    // Display ores table
    if (data.compressed_ores && data.compressed_ores.length > 0) {
        oresListContent.innerHTML = `
            <table class="table table-sm table-striped table-hover align-middle mb-0 small">
                <thead class="table-light">
                    <tr>
                        <th>${escapeHtml(__('Compressed Ore'))}</th>
                        <th class="text-end">${escapeHtml(__('Quantity'))}</th>
                        <th class="text-end">${escapeHtml(__('Portions'))}</th>
                        <th class="text-end">${escapeHtml(__('Unit Price'))}</th>
                        <th class="text-end">${escapeHtml(__('Total Cost'))}</th>
                        <th class="text-end">${escapeHtml(__('Volume (m³)'))}</th>
                    </tr>
                </thead>
                <tbody>
                    ${data.compressed_ores.map(ore => `
                        <tr>
                            <td class="fw-semibold">
                                ${escapeHtml(ore.type_name)}
                                ${ore.refine_rate_percent ? `<span class="badge bg-secondary-subtle text-body-secondary border ms-1 small" title="${escapeHtml(__('Effective refine rate'))}">${Number(ore.refine_rate_percent).toFixed(1)}%</span>` : ''}
                            </td>
                            <td class="text-end font-monospace">${Number(ore.quantity).toLocaleString()}</td>
                            <td class="text-end text-muted font-monospace">${Number(ore.portions || Math.floor(ore.quantity / (ore.portion_size || 100))).toLocaleString()} × ${ore.portion_size || 100}</td>
                            <td class="text-end font-monospace">${Number(ore.unit_price).toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2})} ISK</td>
                            <td class="text-end fw-semibold font-monospace">${Number(ore.total_cost).toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2})} ISK</td>
                            <td class="text-end text-muted font-monospace">${Number(ore.total_volume_m3 || 0).toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2})} m³</td>
                        </tr>
                    `).join('')}
                </tbody>
            </table>
        `;
    } else {
        oresListContent.innerHTML = '<div class="text-muted">No compressed ores calculated.</div>';
    }

    // Display excess minerals if any
    const excessDetails = Array.isArray(data.excess_minerals_details) && data.excess_minerals_details.length > 0
        ? data.excess_minerals_details
        : Object.entries(data.excess_minerals || {}).map(([typeId, qty]) => ({
            type_id: parseInt(typeId),
            type_name: getMineralNameById(parseInt(typeId)),
            quantity: qty,
            unit_price: 0,
            total_value: 0
        }));

    if (excessDetails.length > 0) {
        excessMineralsList.innerHTML = excessDetails.map(item => {
            const valText = item.total_value > 0 ? ` (${formatPrice(item.total_value)})` : '';
            return `<div class="badge bg-light text-dark border p-2"><strong>${escapeHtml(item.type_name)}</strong>: +${Number(item.quantity).toLocaleString()}${valText}</div>`;
        }).join('');
        excessMineralsDiv.style.display = 'block';
    } else {
        excessMineralsDiv.style.display = 'none';
    }

    // Show results and action buttons
    document.getElementById('conversionResults').style.display = 'block';
    document.getElementById('calculateOresBtn').style.display = 'none';
    document.getElementById('copyOresBtn').style.display = '';
    document.getElementById('applyOresBtn').style.display = '';
}

function showConversionError(message) {
    const errorDiv = document.getElementById('conversionError');
    errorDiv.textContent = message;
    errorDiv.style.display = 'block';
}

function applyCompressedOres() {
    if (!conversionResultData || !conversionResultData.compressed_ores) {
        alert('No conversion results to apply.');
        return;
    }

    const mineralsToRemove = getMineralsFromFinancialTable();
    const mineralTypeIds = mineralsToRemove
        .map((mineral) => Number(mineral.type_id) || 0)
        .filter((typeId) => typeId > 0);
    const existingOreSnapshots = [];
    const oreRowKeys = [];

    conversionResultData.compressed_ores.forEach((ore) => {
        const oreTypeId = Number(ore.type_id) || 0;
        if (oreTypeId <= 0) {
            return;
        }
        const rowKey = `manual-material:${oreTypeId}`;
        oreRowKeys.push(rowKey);
        existingOreSnapshots.push({
            rowKey,
            item: cloneCraftUiJsonValue(CRAFT_MANUAL_FINANCIAL_STATE.itemsByRowKey.get(rowKey) || null, null),
        });
    });

    appliedMineralConversionState = {
        mineralTypeIds: Array.from(new Set(mineralTypeIds)),
        previouslyExcludedMineralTypeIds: mineralTypeIds.filter((typeId) => CRAFT_MANUAL_FINANCIAL_STATE.excludedTypeIds.has(typeId)),
        oreSnapshots: existingOreSnapshots,
        oreRowKeys: Array.from(new Set(oreRowKeys)),
    };

    excludeBaseFinancialTypeIds(mineralTypeIds);
    removeManualFinancialStateItemsByTypeIds(mineralTypeIds);

    conversionResultData.compressed_ores.forEach(ore => {
        const rowKey = `manual-material:${Number(ore.type_id) || 0}`;
        const existingItem = CRAFT_MANUAL_FINANCIAL_STATE.itemsByRowKey.get(rowKey) || null;
        const existingQuantity = Math.max(0, Math.ceil(Number(existingItem?.quantity) || 0));
        const oreQuantity = Math.max(0, Math.ceil(Number(ore.quantity) || 0));
        if (oreQuantity <= 0) {
            return;
        }

        upsertManualFinancialStateItem({
            typeId: ore.type_id,
            typeName: ore.type_name,
            quantity: existingQuantity + oreQuantity,
            marketGroup: ore.market_group || ore.marketGroup || '',
            rowKey,
            realPrice: ore.unit_price,
            fuzzworkPrice: ore.unit_price,
        });
    });

    if (typeof updateFinancialTabFromState === 'function') {
        updateFinancialTabFromState();
    } else if (typeof recalcFinancials === 'function') {
        recalcFinancials();
    }
    updateMineralConversionActionButtons();
    scheduleCraftUiStateSave();

    // Close modal
    const modalEl = document.getElementById('convertMineralsModal');
    bootstrap.Modal.getOrCreateInstance(modalEl).hide();
}

function includeBaseFinancialTypeIds(typeIds) {
    (Array.isArray(typeIds) ? typeIds : []).forEach((typeId) => {
        const numericTypeId = Number(typeId) || 0;
        if (numericTypeId > 0) {
            CRAFT_MANUAL_FINANCIAL_STATE.excludedTypeIds.delete(numericTypeId);
        }
    });
}

function removeManualFinancialStateItemsByRowKeys(rowKeys) {
    (Array.isArray(rowKeys) ? rowKeys : []).forEach((rowKey) => {
        const normalizedKey = String(rowKey || '').trim();
        if (normalizedKey) {
            CRAFT_MANUAL_FINANCIAL_STATE.itemsByRowKey.delete(normalizedKey);
        }
    });
}

function resetCompressedOresToMinerals() {
    const snapshot = getActiveMineralConversionState();
    if (!snapshot) {
        return;
    }

    includeBaseFinancialTypeIds(snapshot.mineralTypeIds);
    removeManualFinancialStateItemsByRowKeys(snapshot.oreRowKeys);

    (Array.isArray(snapshot.oreSnapshots) ? snapshot.oreSnapshots : []).forEach((entry) => {
        if (entry && entry.item) {
            upsertManualFinancialStateItem(entry.item);
        }
    });

    excludeBaseFinancialTypeIds(snapshot.previouslyExcludedMineralTypeIds);
    appliedMineralConversionState = null;

    if (typeof updateFinancialTabFromState === 'function') {
        updateFinancialTabFromState();
    } else if (typeof recalcFinancials === 'function') {
        recalcFinancials();
    }
    updateMineralConversionActionButtons();
    scheduleCraftUiStateSave();
}

async function copyCompressedOresToClipboard() {
    if (!conversionResultData || !Array.isArray(conversionResultData.compressed_ores) || conversionResultData.compressed_ores.length === 0) {
        showConversionError('No compressed ores to copy.');
        return;
    }

    const payload = conversionResultData.compressed_ores
        .map(ore => `${ore.type_name}\t${ore.quantity}`)
        .join('\n');
    const copyBtn = document.getElementById('copyOresBtn');

    try {
        if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
            await navigator.clipboard.writeText(payload);
        } else {
            const textarea = document.createElement('textarea');
            textarea.value = payload;
            textarea.setAttribute('readonly', '');
            textarea.style.position = 'absolute';
            textarea.style.left = '-9999px';
            document.body.appendChild(textarea);
            textarea.select();
            document.execCommand('copy');
            document.body.removeChild(textarea);
        }

        if (copyBtn) {
            copyBtn.textContent = 'Copied';
            window.setTimeout(() => {
                copyBtn.textContent = 'Copy Ores';
            }, 1500);
        }
    } catch (error) {
        showConversionError(`Failed to copy compressed ores: ${error.message}`);
    }
}

function getMineralNameById(typeId) {
    const minerals = getMineralsFromFinancialTable();
    const found = minerals.find(m => m.type_id === typeId);
    return found ? found.type_name : (MINERAL_NAMES[typeId] || `Mineral ${typeId}`);
}

function getCookie(name) {
    let cookieValue = null;
    if (document.cookie && document.cookie !== '') {
        const cookies = document.cookie.split(';');
        for (let i = 0; i < cookies.length; i++) {
            const cookie = cookies[i].trim();
            if (cookie.substring(0, name.length + 1) === (name + '=')) {
                cookieValue = decodeURIComponent(cookie.substring(name.length + 1));
                break;
            }
        }
    }
    return cookieValue;
}

// ==================== BUILD SCHEDULE & GANTT CHART ====================

let buildScheduleData = null;
let ganttZoomLevel = 1.0;
let scheduleTrackingState = { characterIds: [], lastResult: null, jobsLastSynced: null, freshness: null };
// Bounded client auto-refresh; the server also throttles each character.
const SCHEDULE_TRACKING_MIN_AUTO_REFRESH_SECONDS = 300;
const scheduleTrackingTimer = { handle: null, nextAtMs: 0, intervalSeconds: 900 };

function collectScheduleTrackingStateSnapshot() {
    return cloneCraftUiJsonValue(scheduleTrackingState, { characterIds: [], lastResult: null });
}

function applyScheduleTrackingStateSnapshot(snapshot) {
    if (!snapshot || typeof snapshot !== 'object') return;
    scheduleTrackingState = {
        characterIds: Array.isArray(snapshot.characterIds)
            ? snapshot.characterIds.map((id) => Number(id) || 0).filter((id) => id > 0)
            : [],
        lastResult: snapshot.lastResult && typeof snapshot.lastResult === 'object'
            ? cloneCraftUiJsonValue(snapshot.lastResult, null) : null,
        // Kept so a reload still says how old the ESI data was.
        jobsLastSynced: typeof snapshot.jobsLastSynced === 'string' ? snapshot.jobsLastSynced : null,
        freshness: snapshot.freshness && typeof snapshot.freshness === 'object'
            ? cloneCraftUiJsonValue(snapshot.freshness, null) : null,
    };
    renderScheduleTrackingControls();
}

function describeTrackingFreshness(freshness) {
    if (!freshness || !freshness.state) return '';
    if (freshness.state === 'unavailable') {
        return __('Live tracking is unavailable: none of the selected characters has a token with the industry jobs scope. The schedule is unchanged.');
    }
    if (freshness.state === 'stale') {
        return freshness.reason === 'never_synced'
            ? __('No ESI job data has been synced for these characters yet, so statuses may be missing.')
            : __('ESI job data is stale; statuses may be out of date until the next sync.');
    }
    return '';
}

function stopScheduleTrackingAutoRefresh() {
    if (scheduleTrackingTimer.handle) {
        window.clearInterval(scheduleTrackingTimer.handle);
        scheduleTrackingTimer.handle = null;
    }
    scheduleTrackingTimer.nextAtMs = 0;
    const countdown = document.getElementById('scheduleTrackingCountdown');
    if (countdown) countdown.textContent = '';
}

// One timer per page, only while opted in with characters selected and the
// page visible. It re-uses the manual refresh path, which the server throttles.
function armScheduleTrackingAutoRefresh(intervalSeconds) {
    const optedIn = Boolean(document.getElementById('scheduleTrackingOptIn')?.checked);
    if (!optedIn || !scheduleTrackingState.characterIds.length || scheduleTrackingState.freshness?.state === 'unavailable') {
        stopScheduleTrackingAutoRefresh();
        return;
    }
    scheduleTrackingTimer.intervalSeconds = Math.max(
        SCHEDULE_TRACKING_MIN_AUTO_REFRESH_SECONDS,
        Math.floor(Number(intervalSeconds) || scheduleTrackingTimer.intervalSeconds)
    );
    scheduleTrackingTimer.nextAtMs = Date.now() + scheduleTrackingTimer.intervalSeconds * 1000;
    if (scheduleTrackingTimer.handle) return;
    scheduleTrackingTimer.handle = window.setInterval(() => {
        const countdown = document.getElementById('scheduleTrackingCountdown');
        const remainingMs = scheduleTrackingTimer.nextAtMs - Date.now();
        if (countdown) {
            countdown.textContent = remainingMs > 0
                ? `${__('Next automatic check in')} ${formatBuyBpcsCacheCountdown(remainingMs / 1000)}`
                : '';
        }
        if (remainingMs <= 0 && document.visibilityState === 'visible') {
            scheduleTrackingTimer.nextAtMs = Date.now() + scheduleTrackingTimer.intervalSeconds * 1000;
            refreshScheduleTracking({ automatic: true });
        }
    }, 1000);
}


function renderScheduleTrackingControls({ keepStatus = false } = {}) {
    const container = document.getElementById('scheduleTrackingCharacters');
    const button = document.getElementById('refreshScheduleTrackingBtn');
    const status = document.getElementById('scheduleTrackingStatus');
    if (!container) return;
    const hasSchedule = Boolean(buildScheduleData && Array.isArray(buildScheduleData.jobs) && buildScheduleData.jobs.length);
    const optedIn = Boolean(document.getElementById('scheduleTrackingOptIn')?.checked);
    container.innerHTML = characterSlots.map((character) => {
        const id = Number(character.character_id) || 0;
        const checked = scheduleTrackingState.characterIds.includes(id) ? ' checked' : '';
        return `<label class="form-check form-check-inline small"><input class="form-check-input schedule-tracking-character" type="checkbox" value="${id}"${checked}${(!id || !optedIn) ? ' disabled' : ''}> <span class="form-check-label">${escapeHtml(character.character_name || String(id))}</span></label>`;
    }).join('');
    container.querySelectorAll('.schedule-tracking-character').forEach((input) => input.addEventListener('change', () => {
        scheduleTrackingState.characterIds = Array.from(container.querySelectorAll('.schedule-tracking-character:checked')).map((el) => Number(el.value)).filter((id) => id > 0);
        scheduleCraftUiStateSave();
    }));
    if (button) button.disabled = !(hasSchedule && optedIn && scheduleTrackingState.characterIds.length);
    // keepStatus lets a caller leave its own message (queued sync, error) in
    // place; re-rendering the checkboxes must not silently erase it.
    if (!keepStatus && status && scheduleTrackingState.lastResult?.refreshed_at) {
        const tracking = scheduleTrackingState.lastResult;
        const counts = tracking.counts || {};
        // Name each state rather than lumping everything into "matched": a
        // cancelled or unmatched job is not the same news as a running one.
        const labels = {
            running: __('running'),
            delayed: __('delayed'),
            completed: __('completed'),
            cancelled: __('cancelled'),
            unmatched: __('not matched'),
        };
        const detail = ['running', 'delayed', 'completed', 'cancelled', 'unmatched']
            .filter((key) => counts[key])
            .map((key) => `${counts[key]} ${labels[key]}`)
            .join(', ');
        const parts = [
            `${tracking.matched || 0} ${__('job(s) matched')}${detail ? ` (${detail})` : ''}.`,
            `${__('Reconciled')}: ${formatIsoDateTime(tracking.refreshed_at)}.`,
        ];
        // Two different clocks: when we last reconciled, and how old the ESI
        // job data being reconciled actually is.
        if (scheduleTrackingState.jobsLastSynced) {
            parts.push(`${__('ESI jobs last synced')}: ${formatIsoDateTime(scheduleTrackingState.jobsLastSynced)}.`);
        } else {
            parts.push(__('No synced ESI job data yet for the selected characters.'));
        }
        const freshnessNote = describeTrackingFreshness(scheduleTrackingState.freshness);
        if (freshnessNote) {
            parts.push(freshnessNote);
        }
        status.textContent = parts.join(' ');
        status.classList.toggle('text-warning', Boolean(freshnessNote));
        status.classList.toggle('text-muted', !freshnessNote);
    }
    const resnapshotBtn = document.getElementById('resnapshotScheduleTrackingBtn');
    if (resnapshotBtn) resnapshotBtn.disabled = !(hasSchedule && optedIn && scheduleTrackingState.characterIds.length);
    if (!optedIn) {
        stopScheduleTrackingAutoRefresh();
    } else if (hasSchedule && scheduleTrackingState.lastResult && !scheduleTrackingTimer.handle) {
        // A restored, opted-in simulation resumes its bounded auto-refresh.
        armScheduleTrackingAutoRefresh();
    }
}

/** Human-readable duration for a cooldown hint. */
function formatRetryHint(seconds) {
    const total = Math.max(0, Number(seconds) || 0);
    if (total <= 0) return '';
    if (total < 60) return `${total}s`;
    return `${Math.ceil(total / 60)}m`;
}

async function refreshScheduleTracking({ automatic = false, resetAnchor = false } = {}) {
    const status = document.getElementById('scheduleTrackingStatus');
    const button = document.getElementById('refreshScheduleTrackingBtn');
    const previousCompleted = new Set(
        (scheduleTrackingState.lastResult?.results || [])
            .filter((row) => row?.status === 'completed')
            .map((row) => Number(row.index))
    );
    const simulationId = Number(new URLSearchParams(window.location.search).get('sim')) || Number(window.BLUEPRINT_DATA?.simulation_id) || 0;
    if (!simulationId) { if (status) status.textContent = __('Save this simulation before refreshing live job status.'); return; }
    if (button) button.disabled = true;
    // An automatic check keeps the last status visible instead of flashing it.
    if (status && !automatic) status.textContent = __('Checking cached industry jobs...');
    try {
        const trackingUrl = String(window.BLUEPRINT_DATA?.urls?.schedule_tracking_refresh || '/indy_hub/api/production-schedule-tracking/refresh/');
        const response = await fetch(trackingUrl, {
            method: 'POST', headers: {'Content-Type': 'application/json', 'X-CSRFToken': getCookie('csrftoken')},
            body: JSON.stringify({simulation_id: simulationId, opt_in: true, character_ids: scheduleTrackingState.characterIds, schedule: buildScheduleData, reset_anchor: Boolean(resetAnchor)}),
        });
        const data = await response.json();
        if (!response.ok || data.error) {
            throw new Error(data.message || data.error || __('Unable to refresh job status.'));
        }
        scheduleTrackingState.lastResult = data.tracking || null;
        scheduleTrackingState.jobsLastSynced = data.jobs_last_synced || null;
        scheduleTrackingState.freshness = data.freshness || null;
        scheduleCraftUiStateSave();
        renderScheduleTrackingControls();
        armScheduleTrackingAutoRefresh(data.auto_refresh_seconds);
        // A chunk that just completed changes what is still to build; refresh
        // the dependent views. Canonical price state and planner choices are
        // untouched because this re-derives from state rather than the DOM.
        const newlyCompleted = (data.tracking?.results || []).some(
            (row) => row?.status === 'completed' && !previousCompleted.has(Number(row.index))
        );
        if (newlyCompleted && typeof updateBuildTabFromState === 'function') {
            updateBuildTabFromState();
        }
        // The planned schedule is never touched by a tracking refresh; repaint
        // so the bars pick up their new status colours.
        if (buildScheduleData && typeof renderGanttChart === 'function') {
            renderGanttChart(buildScheduleData);
            renderSlotRunSummary(buildScheduleData);
        }

        const notes = [];
        if (Array.isArray(data.ignored_character_ids) && data.ignored_character_ids.length) {
            notes.push(__('Some selected characters are not linked to this account and were ignored.'));
        }
        if (Array.isArray(data.cooldown_character_ids) && data.cooldown_character_ids.length) {
            const hint = formatRetryHint(data.retry_seconds);
            notes.push(hint
                ? `${__('Some characters were refreshed recently; try again in')} ${hint}.`
                : __('Some characters were refreshed recently and were not queued again.'));
        }
        if (Array.isArray(data.scheduled_character_ids) && data.scheduled_character_ids.length) {
            notes.push(__('A fresh ESI sync was queued; refresh again when it completes.'));
        }
        if (notes.length && status) {
            status.textContent += ` ${notes.join(' ')}`;
        }
    } catch (error) {
        // Leave the planned schedule intact and say why live data is missing.
        if (status) {
            status.textContent = `${error.message || __('Live job status is currently unavailable.')} ${__('The planned schedule below is unchanged.')}`;
        }
        renderScheduleTrackingControls({ keepStatus: true });
    }
}

// Initialize build schedule functionality
function initBuildSchedule() {
    const calculateBtn = document.getElementById('calculateScheduleBtn');
    const zoomInBtn = document.getElementById('ganttZoomIn');
    const zoomOutBtn = document.getElementById('ganttZoomOut');
    const modeSelect = document.getElementById('buildScheduleMode');
    const targetDaysInput = document.getElementById('buildScheduleTargetDays');
    const trackingOptIn = document.getElementById('scheduleTrackingOptIn');
    const trackingButton = document.getElementById('refreshScheduleTrackingBtn');

    if (calculateBtn) {
        calculateBtn.addEventListener('click', calculateBuildSchedule);
    }

    if (zoomInBtn) {
        zoomInBtn.addEventListener('click', () => {
            ganttZoomLevel = Math.min(ganttZoomLevel * 1.2, 3.0);
            renderGanttChart(buildScheduleData);
            scheduleCraftUiStateSave();
        });
    }

    if (zoomOutBtn) {
        zoomOutBtn.addEventListener('click', () => {
            ganttZoomLevel = Math.max(ganttZoomLevel / 1.2, 0.3);
            renderGanttChart(buildScheduleData);
            scheduleCraftUiStateSave();
        });
    }

    if (modeSelect) {
        modeSelect.addEventListener('change', () => {
            updateBuildScheduleModeControls();
            if (buildScheduleData) {
                showScheduleNotice(__('Scheduling objective changed. Recalculate schedule to refresh the timeline.'));
            }
            scheduleCraftUiStateSave();
        });
    }

    if (targetDaysInput) {
        targetDaysInput.addEventListener('input', () => {
            scheduleCraftUiStateSave();
        });
    }

    trackingOptIn?.addEventListener('change', () => { renderScheduleTrackingControls(); scheduleCraftUiStateSave(); });
    trackingButton?.addEventListener('click', () => refreshScheduleTracking());
    document.getElementById('resnapshotScheduleTrackingBtn')?.addEventListener('click', () => {
        // Replace the stored plan (and its start time) with the schedule shown
        // now, e.g. after recalculating. Matching restarts from this snapshot.
        refreshScheduleTracking({ resetAnchor: true });
    });
    renderScheduleTrackingControls();

    updateBuildScheduleModeControls();

    window.addEventListener('resize', () => {
        if (buildScheduleData && typeof renderGanttChart === 'function') {
            const ganttPane = document.getElementById('ganttChart');
            if (ganttPane && (ganttPane.offsetParent !== null || ganttPane.clientWidth > 0)) {
                renderGanttChart(buildScheduleData);
            }
        }
    });
}

function getBuildScheduleMode() {
    const select = document.getElementById('buildScheduleMode');
    const rawValue = String(select?.value || '').trim();
    if (rawValue === 'fewest_slots' || rawValue === 'component_target') {
        return rawValue;
    }
    return 'fastest';
}

function getBuildScheduleTargetDays() {
    if (getBuildScheduleMode() !== 'component_target') {
        return null;
    }
    const input = document.getElementById('buildScheduleTargetDays');
    const value = Number.parseFloat(String(input?.value || '').trim());
    return Number.isFinite(value) && value > 0 ? value : null;
}

function updateBuildScheduleModeControls() {
    const targetGroup = document.getElementById('buildScheduleTargetDaysGroup');
    if (!targetGroup) {
        return;
    }
    targetGroup.classList.toggle('d-none', getBuildScheduleMode() !== 'component_target');
}

function getBuildScheduleModeLabel(mode) {
    switch (String(mode || '').trim()) {
        case 'fewest_slots':
            return __('Fewest slots possible');
        case 'component_target':
            return __('Finish components within target');
        default:
            return __('The fastest route possible');
    }
}

async function calculateBuildSchedule() {
    // Gather jobs data from current state
    const jobs = gatherJobsDataForSchedule();
    const slots = gatherSlotsDataForSchedule();
    const scheduleMode = getBuildScheduleMode();
    const componentTargetDays = getBuildScheduleTargetDays();

    if (jobs.length === 0) {
        showScheduleError('No items selected for production. Please select items in the Dashboard tab.');
        return;
    }

    if (slots.length === 0) {
        showScheduleError('No build slots selected. Choose at least one free slot in the Build tab before calculating.');
        return;
    }

    if (scheduleMode === 'component_target' && componentTargetDays === null) {
        showScheduleError(__('Enter a valid component target in days.'));
        return;
    }

    // Show loading
    showScheduleLoading(true);
    hideScheduleError();

    // Get build environment settings
    const structureBonus = getBuildStructureTimeBonus();
    const rigBonus = getBuildRigTimeBonus();

    try {
        const response = await fetch('/indy_hub/api/calculate-build-schedule/', {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                'X-CSRFToken': getCookie('csrftoken'),
            },
            body: JSON.stringify({
                jobs: jobs,
                slots: slots,
                structure_time_bonus: structureBonus,
                rig_time_bonus: rigBonus,
                skill_industry: getBuildSkillIndustry(),
                skill_advanced_industry: getBuildSkillAdvanced(),
                schedule_mode: scheduleMode,
                component_target_days: componentTargetDays,
                final_product_type_id: getProductTypeIdValue(),
            }),
        });

        const data = await response.json();

        if (data.error) {
            showScheduleError(data.error);
            return;
        }

        // Store and display schedule
        buildScheduleData = data.schedule;
        displayBuildSchedule(data.schedule);
        // Character cards summarise per-character jobs from this schedule.
        renderBuildPlannerSlotControls(getBuildPlannerCharacterRows());
        scheduleCraftUiStateSave();

    } catch (error) {
        showScheduleError('Failed to calculate build schedule: ' + error.message);
    } finally {
        showScheduleLoading(false);
    }
}

function gatherJobsDataForSchedule() {
    const jobs = [];
    const payload = window.BLUEPRINT_DATA || {};

    if (window.SimulationAPI && typeof window.SimulationAPI.refreshFromDom === 'function') {
        window.SimulationAPI.refreshFromDom();
    }

    // Primary path: reuse the same produced-item model that powers the Build planner.
    if (typeof collectBuildPlannerItems === 'function') {
        const blueprintTypeByProductType = new Map();
        const blueprintConfigs = Array.isArray(payload.blueprint_configs) ? payload.blueprint_configs : [];
        blueprintConfigs.forEach((config) => {
            const productTypeId = Number(config?.product_type_id || config?.productTypeId || 0) || 0;
            const blueprintTypeId = Number(config?.type_id || config?.typeId || 0) || 0;
            if (productTypeId > 0 && blueprintTypeId > 0 && !blueprintTypeByProductType.has(productTypeId)) {
                blueprintTypeByProductType.set(productTypeId, blueprintTypeId);
            }
        });

        const mainProductTypeId = Number(payload.product_type_id || payload.productTypeId || 0) || 0;
        const mainBlueprintTypeId = Number(payload.bp_type_id || payload.type_id || 0) || 0;
        const plannerItems = collectBuildPlannerItems();

        plannerItems.forEach((item) => {
            const itemTypeId = Number(item?.typeId || item?.type_id || 0) || 0;
            const quantityNeeded = Math.max(0, Math.ceil(Number(item?.totalNeeded || item?.total_needed || 0) || 0));
            const quantityPerRun = Math.max(1, Math.ceil(Number(item?.producedPerRun || item?.produced_per_run || 1) || 1));
            const context = item?.context && typeof item.context === 'object' ? item.context : null;
            const fallbackBlueprintTypeId = itemTypeId === mainProductTypeId ? mainBlueprintTypeId : 0;
            const blueprintTypeId = Number(
                context?.blueprintTypeId
                || context?.blueprint_type_id
                || blueprintTypeByProductType.get(itemTypeId)
                || fallbackBlueprintTypeId
                || (itemTypeId + 1)
                || 0
            ) || 0;

            if (!itemTypeId || quantityNeeded <= 0 || blueprintTypeId <= 0) {
                return;
            }

            jobs.push({
                item_type_id: itemTypeId,
                item_name: String(item?.typeName || item?.type_name || `Item ${itemTypeId}`).trim(),
                blueprint_type_id: blueprintTypeId,
                quantity_needed: quantityNeeded,
                quantity_per_run: quantityPerRun,
                material_efficiency: Number(
                    context?.me
                    ?? context?.materialEfficiency
                    ?? (itemTypeId === mainProductTypeId ? payload.me : 0)
                    ?? 0
                ) || 0,
                time_efficiency: Number(
                    context?.te
                    ?? context?.timeEfficiency
                    ?? (itemTypeId === mainProductTypeId ? payload.te : 0)
                    ?? 0
                ) || 0,
            });
        });
    }

    // Legacy fallback for older page state shapes.
    if (jobs.length === 0 && window.SimulationAPI && typeof window.SimulationAPI.getState === 'function') {
        const state = window.SimulationAPI.getState();

        if (state && state.items) {
            // Iterate through items in the production state
            Object.values(state.items).forEach(item => {
                // Only include items marked for production
                if (item.decision === 'prod' && item.quantity_needed > 0) {
                    jobs.push({
                        item_type_id: item.type_id,
                        item_name: item.name || `Item ${item.type_id}`,
                        blueprint_type_id: item.blueprint_type_id || item.type_id + 1,
                        quantity_needed: item.quantity_needed,
                        quantity_per_run: item.quantity_per_run || 1,
                        material_efficiency: item.me || 0,
                        time_efficiency: item.te || 0,
                    });
                }
            });
        }
    }

    // Fallback: try to read from DOM if SimulationAPI not available
    if (jobs.length === 0) {
        const dashboardRows = document.querySelectorAll('[data-prod-item-id]');

        dashboardRows.forEach(row => {
            const itemId = parseInt(row.getAttribute('data-prod-item-id'));
            const decisionSelect = row.querySelector('.prod-decision-select');

            if (!decisionSelect || decisionSelect.value !== 'prod') {
                return; // Skip items not set to production
            }

            const itemName = row.querySelector('.prod-item-name')?.textContent?.trim() || `Item ${itemId}`;
            const blueprintTypeId = parseInt(row.getAttribute('data-blueprint-type-id')) || itemId + 1;
            const quantityNeeded = parseInt(row.querySelector('.prod-quantity-needed')?.textContent?.replace(/,/g, '') || 0);
            const quantityPerRun = parseInt(row.getAttribute('data-quantity-per-run')) || 1;
            const me = parseInt(row.getAttribute('data-me')) || 0;
            const te = parseInt(row.getAttribute('data-te')) || 0;

            if (quantityNeeded > 0) {
                jobs.push({
                    item_type_id: itemId,
                    item_name: itemName,
                    blueprint_type_id: blueprintTypeId,
                    quantity_needed: quantityNeeded,
                    quantity_per_run: quantityPerRun,
                    material_efficiency: me,
                    time_efficiency: te,
                });
            }
        });
    }

    return jobs;
}

// ============================================================================
// CHARACTER SLOT MANAGEMENT
// ============================================================================

let characterSlots = [];

async function initSlotManagement() {
    // Fetch character slots from API
    await loadCharacterSlots();
}

async function loadCharacterSlots() {
    try {
        const response = await fetch('/indy_hub/api/character-slots/', {
            method: 'GET',
            headers: {
                'X-CSRFToken': getCookie('csrftoken'),
            },
        });

        const data = await response.json();

        if (data.error) {
            console.error('Error loading character slots:', data.error);
            renderSlotsError(data.error);
            return;
        }

        characterSlots = data.characters || [];
        renderScheduleTrackingControls();
        if (typeof updateBuildTabFromState === 'function') {
            updateBuildTabFromState();
        }

    } catch (error) {
        console.error('Error fetching character slots:', error);
        renderSlotsError('Failed to load character slots');
    }
}

function renderSlotsError(errorMessage) {
    // Reported in the planner grid now that the duplicate #slotsContainer
    // panel is gone; that grid is the one control users act on.
    const container = document.getElementById('buildSlotCharacters');
    const noSlotsMsg = document.getElementById('noSlotsMessage');

    if (container) {
        container.replaceChildren();
        const alert = document.createElement('div');
        alert.className = 'alert alert-warning d-flex align-items-start mb-0';
        const icon = document.createElement('i');
        icon.className = 'fas fa-triangle-exclamation me-2 mt-1';
        icon.setAttribute('aria-hidden', 'true');
        alert.appendChild(icon);
        const text = document.createElement('div');
        text.textContent = String(errorMessage || '');
        alert.appendChild(text);
        container.appendChild(alert);
    }

    if (noSlotsMsg) {
        noSlotsMsg.style.display = 'none';
    }
}

function gatherSlotsDataForSchedule() {
    const rows = getBuildPlannerCharacterRows();
    if (rows.length > 0) {
        ensureBuildPlannerSlotAssignments(rows);
        return rows
            .map((row) => {
                const selectedSlots = clampBuildPlannerSlotValue(
                    CRAFT_BUILD_PLANNER_STATE.slotAssignments.get(row.characterId) ?? row.availableSlots ?? 0,
                    getBuildPlannerPlanningCap(row)
                );
                return {
                    character_id: row.characterId,
                    character_name: row.name,
                    available_slots: selectedSlots,
                    max_concurrent_jobs: selectedSlots,
                };
            })
            .filter((row) => Number(row.available_slots) > 0);
    }

    // Return empty array if no characters available
    return [];
}

function getBuildStructureTimeBonus() {
    const input = document.getElementById('buildStructureBonus');
    if (input && input.value) {
        const percent = parseFloat(input.value);
        if (!isNaN(percent) && percent >= 0 && percent <= 100) {
            return percent / 100;
        }
    }
    return 0.0;
}

function getBuildRigTimeBonus() {
    const input = document.getElementById('buildRigBonus');
    if (input && input.value) {
        const percent = parseFloat(input.value);
        if (!isNaN(percent) && percent >= 0 && percent <= 100) {
            return percent / 100; // Convert percentage to decimal (20 -> 0.20)
        }
    }
    return 0.0;
}

function getBuildSkillIndustry() {
    const select = document.getElementById('buildSkillIndustry');
    if (select && select.value) {
        const level = parseInt(select.value);
        if (!isNaN(level) && level >= 0 && level <= 5) {
            return level;
        }
    }
    return 5; // Default to max level
}

function getBuildSkillAdvanced() {
    const select = document.getElementById('buildSkillAdvanced');
    if (select && select.value) {
        const level = parseInt(select.value);
        if (!isNaN(level) && level >= 0 && level <= 5) {
            return level;
        }
    }
    return 5; // Default to max level
}

function displayBuildSchedule(schedule) {
    // Hide empty state
    document.getElementById('buildEmptyState').style.display = 'none';

    // Update time summaries
    document.getElementById('scheduleSequentialTime').textContent = schedule.total_sequential_time_formatted;
    document.getElementById('scheduleParallelTime').textContent = schedule.total_parallel_time_formatted;
    document.getElementById('scheduleTimeSaved').textContent = schedule.time_saved_formatted;
    document.getElementById('scheduleEfficiency').textContent = `${schedule.efficiency_percent}% efficiency`;
    const parallelDetail = document.getElementById('scheduleParallelTimeDetail');
    if (parallelDetail) {
        const usedSlotCount = Number(schedule.used_slot_count || schedule.slots?.length || 0) || 0;
        let detailText = `${getBuildScheduleModeLabel(schedule.schedule_mode)} - ${formatInteger(usedSlotCount)} ${usedSlotCount === 1 ? __('slot') : __('slots')}`;
        if (schedule.schedule_mode === 'component_target' && schedule.component_completion_time_formatted) {
            detailText = `${detailText} - ${__('Components ready')}: ${schedule.component_completion_time_formatted}`;
        }
        parallelDetail.textContent = detailText;
    }

    // Show sections
    document.getElementById('ganttSection').style.display = 'block';
    document.getElementById('slotRunSummarySection').style.display = 'block';

    if (schedule.recommendations && schedule.recommendations.length > 0) {
        document.getElementById('recommendationsSection').style.display = 'block';
        displayRecommendations(schedule.recommendations);
    } else {
        document.getElementById('recommendationsSection').style.display = 'none';
    }

    // Render visualizations
    renderGanttChart(schedule);
    renderSlotRunSummary(schedule);
}

// Status -> CSS token + label. Colour never carries meaning alone: every bar
// also gets its status in the tooltip and in the Runs By Job table, and the
// legend names each one.
const CRAFT_GANTT_STATUSES = {
    planned: { token: '--gantt-planned', label: () => __('Planned') },
    running: { token: '--gantt-running', label: () => __('Running') },
    delayed: { token: '--gantt-delayed', label: () => __('Delayed') },
    completed: { token: '--gantt-completed', label: () => __('Completed') },
    cancelled: { token: '--gantt-cancelled', label: () => __('Cancelled') },
    unmatched: { token: '--gantt-unmatched', label: () => __('Not matched') },
};

/** Tracking result row for a planned chunk object (matched by its index). */
function getGanttTrackingRow(job) {
    const results = scheduleTrackingState?.lastResult?.results;
    const jobs = buildScheduleData && Array.isArray(buildScheduleData.jobs) ? buildScheduleData.jobs : [];
    const index = jobs.indexOf(job);
    if (!Array.isArray(results) || index < 0) {
        return null;
    }
    return results.find((entry) => Number(entry?.index) === index) || null;
}

/** Live tracking status for a planned chunk, by its index in schedule.jobs. */
function getGanttJobStatus(jobIndex) {
    const results = scheduleTrackingState?.lastResult?.results;
    if (!Array.isArray(results)) {
        return 'planned';
    }
    const row = results.find((entry) => Number(entry?.index) === Number(jobIndex));
    if (!row) {
        return 'planned';
    }
    if (['running', 'delayed', 'completed', 'cancelled'].includes(row.status)) {
        return row.status;
    }
    return row.status === 'unmatched' ? 'unmatched' : 'planned';
}

function ganttStatusColor(status) {
    const spec = CRAFT_GANTT_STATUSES[status] || CRAFT_GANTT_STATUSES.planned;
    return `var(${spec.token})`;
}

/** The single tooltip node, reused across re-renders. */
function getGanttTooltip() {
    let tip = document.getElementById('craftGanttTooltip');
    if (!tip) {
        tip = document.createElement('div');
        tip.id = 'craftGanttTooltip';
        tip.className = 'craft-gantt-tooltip';
        tip.setAttribute('role', 'tooltip');
        tip.hidden = true;
        document.body.appendChild(tip);
    }
    return tip;
}

function hideGanttTooltip() {
    const tip = document.getElementById('craftGanttTooltip');
    if (tip) {
        tip.hidden = true;
    }
}

/**
 * Fill and position the tooltip for one or more jobs sharing an interval.
 *
 * Content is built with textContent: item and character names come from the
 * SDE and the API and are untrusted.
 */
function showGanttTooltip(entries, anchorRect) {
    if (!Array.isArray(entries) || entries.length === 0) {
        hideGanttTooltip();
        return;
    }
    const tip = getGanttTooltip();
    tip.replaceChildren();

    entries.forEach((entry, index) => {
        if (index > 0) {
            tip.appendChild(document.createElement('hr'));
        }
        const heading = document.createElement('div');
        heading.className = 'fw-semibold mb-1';
        heading.textContent = entry.title;
        tip.appendChild(heading);

        const list = document.createElement('dl');
        entry.rows.forEach(([label, value]) => {
            const dt = document.createElement('dt');
            dt.textContent = label;
            const dd = document.createElement('dd');
            dd.textContent = value;
            list.appendChild(dt);
            list.appendChild(dd);
        });
        tip.appendChild(list);
    });

    tip.hidden = false;
    const tipRect = tip.getBoundingClientRect();
    let left = anchorRect.left + (anchorRect.width / 2) - (tipRect.width / 2);
    left = Math.max(8, Math.min(left, window.innerWidth - tipRect.width - 8));
    let top = anchorRect.top - tipRect.height - 8;
    if (top < 8) {
        top = anchorRect.bottom + 8;
    }
    tip.style.left = `${left}px`;
    tip.style.top = `${top}px`;
}

/** Tooltip content for one scheduled chunk. */
function describeGanttJob(job, slot, status) {
    const start = formatScheduleMoment(job.start_time_seconds);
    const end = formatScheduleMoment(job.end_time_seconds);
    const rows = [
        [__('Runs'), formatInteger(job.runs_required)],
        [__('Lane'), String(slot?.slot_name || slot?.character_name || __('Unassigned'))],
        [__('Start'), start.text],
        [__('End'), end.text],
        [__('Duration'), String(job.total_time_formatted || formatTimeDuration(job.total_time_seconds))],
        [__('Status'), (CRAFT_GANTT_STATUSES[status] || CRAFT_GANTT_STATUSES.planned).label()],
    ];
    const trackingRow = getGanttTrackingRow(job);
    if (trackingRow && trackingRow.reason && status === 'unmatched') {
        rows.push([__('Why not matched'), String(trackingRow.reason)]);
    }
    if (trackingRow && Number.isFinite(Number(trackingRow.duration_delta_seconds)) && trackingRow.duration_delta_seconds !== null) {
        const delta = Number(trackingRow.duration_delta_seconds);
        rows.push([__('Actual vs planned'), `${delta >= 0 ? '+' : '-'}${formatTimeDuration(Math.abs(delta))}`]);
    }
    if ((Number(job.chunk_count) || 1) > 1) {
        // chunk_index/chunk_count are what the backend actually emits; the old
        // tooltip read run_start/run_end, which it never produces.
        rows.splice(1, 0, [__('Chunk'), `${formatInteger(job.chunk_index)} / ${formatInteger(job.chunk_count)}`]);
    }
    if (job.activity_name) {
        rows.push([__('Activity'), String(job.activity_name)]);
    }
    return {
        title: String(job.job_label || job.item_name || __('Production job')),
        rows,
    };
}

function renderGanttChart(schedule) {
    if (!schedule) return;

    const container = document.getElementById('ganttChart');
    if (!container) return;

    const jobs = Array.isArray(schedule.jobs) ? schedule.jobs : [];
    const slots = Array.isArray(schedule.slots) ? schedule.slots : [];

    if (jobs.length === 0) {
        container.replaceChildren();
        const empty = document.createElement('p');
        empty.className = 'text-muted mb-0';
        empty.textContent = __('No jobs to display');
        container.appendChild(empty);
        hideGanttTooltip();
        return;
    }

    const outerContainer = document.getElementById('ganttChartContainer');
    const availableContainerWidth = Math.max(
        600,
        Math.floor(
            (outerContainer ? outerContainer.clientWidth : 0)
            || (container ? container.clientWidth : 0)
            || 1000
        ) - 32
    );
    const labelWidth = 150;
    const leadingGap = 16;
    const baseTimelineWidth = Math.max(420, availableContainerWidth - labelWidth - leadingGap);
    const timelineWidth = Math.max(420, baseTimelineWidth * Math.max(0.3, Number(ganttZoomLevel) || 1.0));
    const chartWidth = Math.max(availableContainerWidth, labelWidth + leadingGap + timelineWidth);
    const rowHeight = 40;
    const headerHeight = 32;
    const chartHeight = (slots.length * rowHeight) + headerHeight;
    const safeMaxTime = Math.max(1, Number(schedule.total_parallel_time_seconds) || 0);

    // Derive the scale from timelineWidth, never baseWidth * zoom: the 420
    // floor means the two stop agreeing below about 0.42 zoom.
    const pixelsPerSecond = timelineWidth / safeMaxTime;
    const timelineStartX = labelWidth + leadingGap;

    let svg = `<svg width="${chartWidth}" height="${chartHeight}" font-size="12" style="width: 100%; min-width: ${chartWidth}px; display: block;">`;
    svg += `<rect x="0" y="0" width="${chartWidth}" height="${chartHeight}" fill="var(--gantt-surface)" rx="8"/>`;

    // Clamped, so a zero-length plan cannot produce a degenerate axis.
    const timeMarkers = calculateTimeMarkers(safeMaxTime);
    svg += '<g class="time-axis">';
    timeMarkers.forEach(marker => {
        const x = timelineStartX + (marker.seconds * pixelsPerSecond);
        svg += `<line x1="${x}" y1="0" x2="${x}" y2="${chartHeight}" stroke="var(--gantt-axis)" stroke-width="1"/>`;
        svg += `<text x="${x + 4}" y="18" fill="var(--gantt-axis-text)" font-size="11">${escapeHtml(marker.label)}</text>`;
    });
    svg += '</g>';

    const statusesPresent = new Set();

    slots.forEach((slot, slotIndex) => {
        const y = headerHeight + (slotIndex * rowHeight);
        const rowFill = slotIndex % 2 === 0 ? 'var(--gantt-row)' : 'var(--gantt-row-alt)';
        svg += `<rect x="0" y="${y}" width="${chartWidth}" height="${rowHeight}" fill="${rowFill}"/>`;
        svg += `<rect x="0" y="${y}" width="${labelWidth}" height="${rowHeight}" fill="var(--gantt-label-panel)"/>`;
        svg += `<text x="8" y="${y + rowHeight / 2 + 4}" fill="var(--gantt-label-text)" font-size="11">${escapeHtml(truncateText(slot.slot_name || slot.character_name || '', 20))}</text>`;

        jobs.forEach((job, jobIndex) => {
            // assigned_slot 0 is a real lane, so compare strictly.
            if (job.assigned_slot !== slot.slot_id) {
                return;
            }
            const startX = timelineStartX + (Number(job.start_time_seconds) || 0) * pixelsPerSecond;
            const width = Math.max(4, (Number(job.total_time_seconds) || 0) * pixelsPerSecond);
            const barY = y + 8;
            const barHeight = rowHeight - 16;
            const status = getGanttJobStatus(jobIndex);
            statusesPresent.add(status);

            const label = `${job.job_label || job.item_name || __('Production job')} — ${(CRAFT_GANTT_STATUSES[status] || CRAFT_GANTT_STATUSES.planned).label()}`;
            // One rect with both fill and stroke: the old separate stroke rect
            // sat on top and swallowed pointer events.
            svg += `<rect class="gantt-bar" data-job-index="${jobIndex}" tabindex="-1" role="img"`
                + ` aria-label="${escapeHtml(label)}"`
                + ` x="${startX}" y="${barY}" width="${width}" height="${barHeight}" rx="4"`
                + ` fill="${ganttStatusColor(status)}" fill-opacity="0.85"`
                + ` stroke="${ganttStatusColor(status)}" stroke-width="2"/>`;

            if (width > 60) {
                const textX = startX + width / 2;
                const textY = barY + barHeight / 2 + 4;
                // Text wears a text token, never the series colour.
                svg += `<text class="gantt-bar-label" x="${textX}" y="${textY}" fill="var(--gantt-label-text)" font-size="10" font-weight="600" text-anchor="middle" pointer-events="none">${escapeHtml(truncateText(job.job_label || job.item_name, 20))}</text>`;
            }
        });
    });

    svg += '</svg>';
    container.innerHTML = svg;

    renderGanttLegend(statusesPresent);
    bindGanttInteractions(container, schedule, slots);
}

/** Identity is never colour-alone: name every status on screen. */
function renderGanttLegend(statusesPresent) {
    const legend = document.getElementById('ganttLegend');
    if (!legend) return;
    legend.replaceChildren();
    if (!statusesPresent || statusesPresent.size <= 1) {
        legend.hidden = true;
        return;
    }
    legend.hidden = false;
    Object.entries(CRAFT_GANTT_STATUSES).forEach(([status, spec]) => {
        if (!statusesPresent.has(status)) {
            return;
        }
        const item = document.createElement('span');
        const key = document.createElement('span');
        key.className = 'craft-gantt-legend-key';
        key.style.background = `var(${spec.token})`;
        item.appendChild(key);
        item.appendChild(document.createTextNode(spec.label()));
        legend.appendChild(item);
    });
}

/**
 * Hover and keyboard interaction.
 *
 * Roving tabindex: the container is the single tab stop and arrow keys move
 * between bars, rather than making a 50-job schedule a 50-stop tab trap.
 */
function bindGanttInteractions(container, schedule, slots) {
    const jobs = Array.isArray(schedule.jobs) ? schedule.jobs : [];
    const slotsById = new Map(slots.map((slot) => [slot.slot_id, slot]));
    const bars = Array.from(container.querySelectorAll('.gantt-bar'));
    if (!bars.length) return;

    const describeBar = (bar) => {
        const jobIndex = Number(bar.getAttribute('data-job-index'));
        const job = jobs[jobIndex];
        if (!job) return null;
        // Every job overlapping this one in the same lane, so a hovered
        // interval reports all of its work rather than only the first bar.
        const overlapping = [];
        jobs.forEach((other, otherIndex) => {
            if (other.assigned_slot !== job.assigned_slot) return;
            const otherStart = Number(other.start_time_seconds) || 0;
            const otherEnd = Number(other.end_time_seconds) || 0;
            const jobStart = Number(job.start_time_seconds) || 0;
            const jobEnd = Number(job.end_time_seconds) || 0;
            if (otherStart < jobEnd && otherEnd > jobStart) {
                overlapping.push({ job: other, index: otherIndex });
            }
        });
        const chosen = overlapping.length ? overlapping : [{ job, index: jobIndex }];
        return chosen.slice(0, 6).map(({ job: entry, index }) => describeGanttJob(
            entry,
            slotsById.get(entry.assigned_slot),
            getGanttJobStatus(index)
        ));
    };

    const showFor = (bar) => {
        const entries = describeBar(bar);
        if (entries) {
            showGanttTooltip(entries, bar.getBoundingClientRect());
        }
    };

    container.addEventListener('pointerover', (event) => {
        const bar = event.target.closest?.('.gantt-bar');
        if (bar) showFor(bar);
    });
    container.addEventListener('pointerout', (event) => {
        if (!event.relatedTarget || !event.relatedTarget.closest?.('.gantt-bar')) {
            hideGanttTooltip();
        }
    });
    // <title> never fires on keyboard focus, so focus gets the same treatment
    // as hover -- which is what the section copy promises.
    container.addEventListener('focusin', (event) => {
        const bar = event.target.closest?.('.gantt-bar');
        if (bar) showFor(bar);
    });
    container.addEventListener('focusout', hideGanttTooltip);

    let activeIndex = 0;
    const focusBar = (index) => {
        const next = Math.max(0, Math.min(index, bars.length - 1));
        bars.forEach((bar, i) => bar.setAttribute('tabindex', i === next ? '0' : '-1'));
        activeIndex = next;
        bars[next].focus?.();
        showFor(bars[next]);
    };
    bars[0].setAttribute('tabindex', '0');
    container.addEventListener('keydown', (event) => {
        if (event.key === 'ArrowRight' || event.key === 'ArrowDown') {
            event.preventDefault();
            focusBar(activeIndex + 1);
        } else if (event.key === 'ArrowLeft' || event.key === 'ArrowUp') {
            event.preventDefault();
            focusBar(activeIndex - 1);
        } else if (event.key === 'Escape') {
            hideGanttTooltip();
        }
    });
}

function calculateTimeMarkers(maxTimeSeconds) {
    const markers = [];

    // Determine appropriate interval
    let interval;
    if (maxTimeSeconds < 3600) {
        interval = 600; // 10 minutes
    } else if (maxTimeSeconds < 86400) {
        interval = 3600; // 1 hour
    } else {
        interval = 86400; // 1 day
    }

    for (let t = 0; t <= maxTimeSeconds; t += interval) {
        markers.push({
            seconds: t,
            label: formatTimeDuration(t),
        });
    }

    return markers;
}

function formatTimeDuration(seconds) {
    if (seconds === 0) return '0s';

    const days = Math.floor(seconds / 86400);
    const hours = Math.floor((seconds % 86400) / 3600);
    const minutes = Math.floor((seconds % 3600) / 60);
    const secs = seconds % 60;

    const parts = [];
    if (days > 0) parts.push(`${days}d`);
    if (hours > 0) parts.push(`${hours}h`);
    if (minutes > 0) parts.push(`${minutes}m`);
    if (secs > 0 || parts.length === 0) parts.push(`${secs}s`);

    return parts.slice(0, 2).join(' '); // Show max 2 units
}

function truncateText(text, maxLength) {
    if (text.length <= maxLength) return text;
    return text.substring(0, maxLength - 3) + '...';
}

/**
 * Absolute plan start, when one is known.
 *
 * Schedule times are offsets from the start of the plan. The tracking refresh
 * already returns an absolute anchor and the client was receiving it and
 * throwing it away; use it when present so the table can show wall-clock.
 */
function getSchedulePlanAnchorMs() {
    const anchor = scheduleTrackingState?.lastResult?.anchor;
    const parsed = anchor ? Date.parse(anchor) : NaN;
    return Number.isFinite(parsed) ? parsed : 0;
}

function formatScheduleMoment(offsetSeconds) {
    const seconds = Math.max(0, Number(offsetSeconds) || 0);
    const anchorMs = getSchedulePlanAnchorMs();
    const relative = formatTimeDuration(seconds);
    if (!anchorMs) {
        return { text: relative, title: '' };
    }
    const absolute = new Date(anchorMs + seconds * 1000);
    return { text: absolute.toLocaleString(), title: relative };
}

/**
 * One row per scheduled chunk.
 *
 * This is the table view the Gantt's accessible fallback promises, so it has
 * to carry the same information: grouping by item and character collapsed
 * every chunk into a "2 slots x 4 runs" string and a min/max envelope, which
 * is strictly less than the chart shows.
 */
function renderSlotRunSummary(schedule) {
    const tbody = document.getElementById('slotRunSummaryBody');
    if (!tbody) return;

    const jobs = Array.isArray(schedule?.jobs) ? schedule.jobs : [];
    const slots = Array.isArray(schedule?.slots) ? schedule.slots : [];
    tbody.replaceChildren();

    const slotsById = new Map(slots.map((slot) => [Number(slot.slot_id), slot]));
    const rows = jobs
        .map((job, jobIndex) => {
            // assigned_slot of 0 is a real lane id, so an unassigned job must
            // not be coerced into matching the first lane.
            const assigned = job.assigned_slot;
            const slot = (assigned === null || assigned === undefined)
                ? null
                : slotsById.get(Number(assigned)) || null;
            return { job, slot, jobIndex };
        })
        .sort((left, right) => {
            const byStart = (Number(left.job.start_time_seconds) || 0) - (Number(right.job.start_time_seconds) || 0);
            if (byStart !== 0) return byStart;
            return String(left.job.job_label || left.job.item_name || '')
                .localeCompare(String(right.job.job_label || right.job.item_name || ''), undefined, { sensitivity: 'base' });
        });

    if (!rows.length) {
        // A restored snapshot with a mismatched shape used to render a blank
        // table under a visible heading, with no explanation.
        const empty = document.createElement('tr');
        const cell = document.createElement('td');
        cell.colSpan = 9;
        cell.className = 'text-muted text-center py-3';
        cell.textContent = __('No scheduled jobs to show. Calculate a schedule to populate this table.');
        empty.appendChild(cell);
        tbody.appendChild(empty);
        return;
    }

    let unassigned = 0;
    rows.forEach(({ job, slot, jobIndex }) => {
        if (!slot) {
            unassigned += 1;
        }
        const startMoment = formatScheduleMoment(job.start_time_seconds);
        const endMoment = formatScheduleMoment(job.end_time_seconds);
        const chunkLabel = (Number(job.chunk_count) || 1) > 1
            ? `${formatInteger(job.chunk_index)} / ${formatInteger(job.chunk_count)}`
            : '-';

        // Live status and planned-vs-actual, when a tracking refresh has run.
        const trackingRow = (scheduleTrackingState.lastResult?.results || [])
            .find((entry) => Number(entry?.index) === jobIndex);
        const statusKey = trackingRow?.status || 'planned';
        const statusLabel = (CRAFT_GANTT_STATUSES[statusKey] || CRAFT_GANTT_STATUSES.planned).label();
        const deltaSeconds = Number(trackingRow?.duration_delta_seconds);
        let actualText = '-';
        if (Number.isFinite(deltaSeconds)) {
            const sign = deltaSeconds > 0 ? '+' : (deltaSeconds < 0 ? '-' : '');
            actualText = deltaSeconds === 0
                ? __('on plan')
                : `${sign}${formatTimeDuration(Math.abs(deltaSeconds))}`;
        }

        const row = document.createElement('tr');
        const cells = [
            { text: String(job.item_name || job.job_label || '-'), className: 'fw-semibold' },
            { text: chunkLabel, className: 'text-end text-muted' },
            { text: slot ? String(slot.slot_name || slot.character_name || '-') : __('Unassigned'), className: slot ? '' : 'text-warning' },
            { text: formatInteger(job.runs_required), className: 'text-end fw-semibold' },
            { text: startMoment.text, title: startMoment.title },
            { text: endMoment.text, title: endMoment.title },
            { text: String(job.total_time_formatted || formatTimeDuration(job.total_time_seconds)), className: 'text-end' },
            { text: statusLabel, className: statusKey === 'planned' ? 'text-muted' : '' },
            { text: actualText, className: 'text-end text-muted', title: __('Observed duration minus planned duration.') },
        ];
        cells.forEach((spec) => {
            const cell = document.createElement('td');
            if (spec.className) cell.className = spec.className;
            if (spec.title) cell.title = spec.title;
            // Item and character names are untrusted data.
            cell.textContent = spec.text;
            row.appendChild(cell);
        });
        tbody.appendChild(row);
    });

    if (unassigned > 0) {
        const note = document.createElement('tr');
        const cell = document.createElement('td');
        cell.colSpan = 9;
        cell.className = 'text-warning small';
        cell.textContent = `${formatInteger(unassigned)} ${__('job(s) could not be matched to a lane in this schedule.')}`;
        note.appendChild(cell);
        tbody.appendChild(note);
    }
}

function findRecommendationTarget(target) {
    if (!target || typeof target !== 'object') {
        return null;
    }
    if (target.element_id) {
        return document.getElementById(String(target.element_id));
    }
    if (target.character_id) {
        return document.querySelector(
            `input[data-build-slot-character-id="${Number(target.character_id) || 0}"]`
        );
    }
    return null;
}

const CRAFT_RECOMMENDATION_STYLES = Object.freeze({
    info: { alert: 'alert-info', icon: 'fa-info-circle' },
    warning: { alert: 'alert-warning', icon: 'fa-exclamation-triangle' },
    success: { alert: 'alert-success', icon: 'fa-check-circle' },
    danger: { alert: 'alert-danger', icon: 'fa-exclamation-circle' },
    error: { alert: 'alert-danger', icon: 'fa-exclamation-circle' },
});

function displayRecommendations(recommendations) {
    const container = document.getElementById('recommendationsList');
    if (!container) return;

    container.replaceChildren();
    (Array.isArray(recommendations) ? recommendations : []).forEach((rec) => {
        // Tolerate the old plain-string shape from a persisted snapshot.
        const record = (rec && typeof rec === 'object') ? rec : { message: String(rec || '') };
        const style = CRAFT_RECOMMENDATION_STYLES[record.severity] || CRAFT_RECOMMENDATION_STYLES.info;

        const wrapper = document.createElement('div');
        wrapper.className = `alert ${style.alert} d-flex align-items-start mb-2`;

        const icon = document.createElement('i');
        icon.className = `fas ${style.icon} me-2 mt-1`;
        icon.setAttribute('aria-hidden', 'true');
        wrapper.appendChild(icon);

        const body = document.createElement('div');
        body.className = 'flex-grow-1';
        // Scheduler messages embed item and character names, which are
        // untrusted data; textContent rather than markup concatenation.
        body.textContent = String(record.message || '');

        const targetEl = findRecommendationTarget(record.target);
        if (targetEl) {
            const jump = document.createElement('button');
            jump.type = 'button';
            jump.className = 'btn btn-link btn-sm p-0 ms-2 align-baseline';
            jump.textContent = __('Show me');
            jump.addEventListener('click', () => {
                targetEl.scrollIntoView({ behavior: 'smooth', block: 'center' });
                if (typeof targetEl.focus === 'function') {
                    targetEl.focus({ preventScroll: true });
                }
            });
            body.appendChild(jump);
        }

        wrapper.appendChild(body);
        container.appendChild(wrapper);
    });
}

function showScheduleLoading(show) {
    const alert = document.getElementById('scheduleLoadingAlert');
    if (alert) {
        if (show) {
            alert.classList.remove('d-none');
        } else {
            alert.classList.add('d-none');
        }
    }
}

function showScheduleError(message) {
    showScheduleMessage(message, 'danger');
}

function showScheduleNotice(message) {
    showScheduleMessage(message, 'warning');
}

function showScheduleMessage(message, variant = 'danger') {
    const alert = document.getElementById('scheduleErrorAlert');
    if (alert) {
        alert.className = `alert alert-${variant}`;
        alert.textContent = message;
        alert.classList.remove('d-none');
    }
}

function hideScheduleError() {
    const alert = document.getElementById('scheduleErrorAlert');
    if (alert) {
        alert.classList.add('d-none');
    }
}

// Initialize build schedule on load
document.addEventListener('DOMContentLoaded', () => {
    syncCraftFinalProductLabel();
    initBuildSchedule();
    initSlotManagement();
});

// ============================================================================
// IMPORT FEES CALCULATION
// ============================================================================

let importFeesCache = null;
let importFeesActualCostDirty = false;
let importFeesLoading = false;

function getImportFeesRouteOptions() {
    const routes = window.BLUEPRINT_DATA?.freight_routes;
    return Array.isArray(routes) ? routes : [];
}

function getSelectedImportFeesRoutePricingId() {
    const routeSelect = document.getElementById('importFeesRouteSelect');
    if (!routeSelect) {
        return '';
    }
    return String(routeSelect.value || '').trim();
}

function getSelectedImportFeesRoute() {
    const pricingId = getSelectedImportFeesRoutePricingId();
    if (!pricingId) {
        return null;
    }
    return getImportFeesRouteOptions().find((route) => String(route?.pricing_id || '') === pricingId) || null;
}

function getImportFeesActualInput() {
    return document.getElementById('shippingActualPrice');
}

function getImportFeesActualCost() {
    const input = getImportFeesActualInput();
    if (!input) {
        return null;
    }
    const rawValue = String(input.value || '').trim();
    if (!rawValue) {
        return null;
    }
    const value = getCraftPriceInputValue(input);
    return Number.isFinite(value) && value >= 0 ? value : null;
}

function setImportFeesActualCost(value, { markDirty = false } = {}) {
    const input = getImportFeesActualInput();
    if (!input) {
        return;
    }

    const numericValue = Number(value);
    const normalizedValue = Number.isFinite(numericValue) && numericValue >= 0 ? numericValue : 0;
    setCraftPriceInputValue(input, normalizedValue);
    importFeesActualCostDirty = markDirty === true;
    updatePriceInputManualState(input, importFeesActualCostDirty && normalizedValue > 0);

    if (typeof recalcFinancials === 'function') {
        recalcFinancials();
    }
}

function setImportFeesAutoQuoteValue(value) {
    const input = document.getElementById('shippingAutoPrice');
    if (!input) {
        return;
    }
    const numericValue = Number(value);
    setCraftPriceInputValue(input, Number.isFinite(numericValue) && numericValue >= 0 ? numericValue : 0);
}

function resetImportFeesState({ save = false } = {}) {
    importFeesCache = null;
    importFeesLoading = false;
    setImportFeesAutoQuoteValue(0);
    setImportFeesActualCost(0, { markDirty: false });
    updateImportFeesDisplay();
    if (save) {
        scheduleCraftUiStateSave();
    }
}

function getEffectiveImportFeesCost() {
    const actualCost = getImportFeesActualCost();
    if (actualCost !== null) {
        return Math.max(0, Number(actualCost) || 0);
    }

    const selectedRoute = getSelectedImportFeesRoute();
    if (
        selectedRoute
        && importFeesCache
        && String(importFeesCache?.pricing_id || '') === String(selectedRoute?.pricing_id || '')
    ) {
        return Math.max(0, Number(importFeesCache?.freight_cost) || 0);
    }

    const autoQuoteInput = document.getElementById('shippingAutoPrice');
    return Math.max(0, getCraftPriceInputValue(autoQuoteInput));
}

function renderShippingFeeBreakdown() {
    const sectionEl = document.getElementById('shippingFeeBreakdownSection');
    const statusEl = document.getElementById('shippingFeeBreakdownStatus');
    const bodyEl = document.getElementById('shippingFeeBreakdownBody');
    if (!sectionEl || !statusEl || !bodyEl) {
        return;
    }

    const totalVolumeEl = document.getElementById('shippingFeeBreakdownTotalVolume');
    const totalCollateralEl = document.getElementById('shippingFeeBreakdownTotalCollateral');
    const totalQuotedEl = document.getElementById('shippingFeeBreakdownTotalQuoted');
    const totalActualEl = document.getElementById('shippingFeeBreakdownTotalActual');
    const totalContractsEl = document.getElementById('shippingFeeBreakdownTotalContracts');

    const resetTotals = () => {
        if (totalContractsEl) totalContractsEl.textContent = __('0 Contracts');
        if (totalVolumeEl) totalVolumeEl.textContent = '0 m3';
        if (totalCollateralEl) totalCollateralEl.textContent = formatPrice(0);
        if (totalQuotedEl) totalQuotedEl.textContent = formatPrice(0);
        if (totalActualEl) totalActualEl.textContent = formatPrice(0);
    };

    bodyEl.innerHTML = '';
    resetTotals();

    const selectedRoute = getSelectedImportFeesRoute();
    if (!selectedRoute) {
        sectionEl.classList.add('d-none');
        statusEl.textContent = '';
        return;
    }

    sectionEl.classList.remove('d-none');

    const selectedPricingId = String(selectedRoute?.pricing_id || '');
    const cacheMatchesSelection = Boolean(
        importFeesCache && String(importFeesCache?.pricing_id || '') === selectedPricingId
    );
    const routeLabel = String(selectedRoute?.route_label || '').trim();
    const routeName = String(selectedRoute?.route_name || '').trim();
    const routeText = routeLabel || routeName || __('Selected route');
    const quotedFee = cacheMatchesSelection ? Math.max(0, Number(importFeesCache?.freight_cost) || 0) : 0;
    const volume = cacheMatchesSelection ? Math.max(0, Number(importFeesCache?.total_volume_m3) || 0) : 0;
    const collateral = cacheMatchesSelection ? Math.max(0, Number(importFeesCache?.total_collateral_isk) || 0) : 0;
    const actualCost = getEffectiveImportFeesCost();
    const contracts = cacheMatchesSelection && Array.isArray(importFeesCache?.contracts)
        ? importFeesCache.contracts
        : [];
    const contractCount = cacheMatchesSelection
        ? Math.max(0, Number(importFeesCache?.contract_count) || contracts.length)
        : 0;
    const maxVolume = cacheMatchesSelection ? Number(importFeesCache?.max_volume_m3) || 0 : 0;
    const maxCollateral = cacheMatchesSelection ? Number(importFeesCache?.max_collateral_isk) || 0 : 0;
    const issues = cacheMatchesSelection && Array.isArray(importFeesCache?.issues)
        ? importFeesCache.issues.filter(Boolean)
        : [];

    if (importFeesLoading) {
        statusEl.textContent = __('Calculating shipping...');
    } else if (issues.length > 0) {
        statusEl.textContent = issues.join(', ');
    } else if (cacheMatchesSelection) {
        const limitParts = [];
        if (maxVolume > 0) {
            limitParts.push(`${formatNumber(maxVolume)} m3 ${__('max volume')}`);
        }
        if (maxCollateral > 0) {
            limitParts.push(`${formatPrice(maxCollateral)} ${__('max collateral')}`);
        }
        const contractLabel = contractCount === 1 ? __('1 one-way contract') : __('{count} one-way contracts').replace('{count}', formatInteger(contractCount));
        statusEl.textContent = limitParts.length > 0
            ? `${contractLabel} - ${limitParts.join(' / ')}`
            : contractLabel;
    } else {
        statusEl.textContent = __('Select prices to refresh the shipping quote.');
    }

    if (contracts.length > 0) {
        contracts.forEach((contract) => {
            const contractNumber = Math.max(0, Number(contract?.contract_number) || 0);
            const contractItems = Array.isArray(contract?.items) ? contract.items : [];
            const contractIssues = Array.isArray(contract?.issues) ? contract.issues.filter(Boolean) : [];
            const contractItemsHtml = contractItems.length > 0
                ? contractItems.map((item) => {
                    const quantity = Math.max(0, Number(item?.quantity) || 0);
                    const itemVolume = Math.max(0, Number(item?.total_volume_m3) || 0);
                    const itemCollateral = Math.max(0, Number(item?.total_collateral_isk) || 0);
                    return `
                        <div class="mb-1">
                            <div class="fw-semibold">${escapeHtml(String(item?.type_name || __('Unknown item')))}</div>
                            <div class="text-muted text-xs">
                                ${escapeHtml(formatInteger(quantity))} - ${escapeHtml(`${formatNumber(itemVolume)} m3`)} - ${escapeHtml(formatPrice(itemCollateral))}
                            </div>
                        </div>
                    `;
                }).join('')
                : `<div class="text-muted text-xs">${escapeHtml(__('No item breakdown available.'))}</div>`;

            const tr = document.createElement('tr');
            tr.innerHTML = `
                <td>
                    <div class="fw-semibold">${escapeHtml(`${__('Contract')} ${contractNumber || (bodyEl.children.length + 1)}`)}</div>
                    <div class="text-muted text-xs">${escapeHtml(routeText)}</div>
                    ${contractIssues.length > 0 ? `<div class="text-warning text-xs mt-1">${escapeHtml(contractIssues.join(', '))}</div>` : ''}
                </td>
                <td>${contractItemsHtml}</td>
                <td class="text-end">${escapeHtml(`${formatNumber(Math.max(0, Number(contract?.volume_m3) || 0))} m3`)}</td>
                <td class="text-end">${escapeHtml(formatPrice(Math.max(0, Number(contract?.collateral_isk) || 0)))}</td>
                <td class="text-end fw-semibold">${escapeHtml(formatPrice(Math.max(0, Number(contract?.freight_cost) || 0)))}</td>
            `;
            bodyEl.appendChild(tr);
        });
    } else {
        const tr = document.createElement('tr');
        tr.innerHTML = `
            <td>
                <div class="fw-semibold">${escapeHtml(routeText)}</div>
            </td>
            <td><div class="text-muted text-xs">${escapeHtml(__('Awaiting contract split data.'))}</div></td>
            <td class="text-end">${escapeHtml(`${formatNumber(volume)} m3`)}</td>
            <td class="text-end">${escapeHtml(formatPrice(collateral))}</td>
            <td class="text-end">${escapeHtml(formatPrice(quotedFee))}</td>
        `;
        bodyEl.appendChild(tr);
    }

    if (totalContractsEl) {
        totalContractsEl.textContent = contractCount === 1
            ? __('1 Contract')
            : __('{count} Contracts').replace('{count}', formatInteger(contractCount));
    }
    if (totalVolumeEl) totalVolumeEl.textContent = `${formatNumber(volume)} m3`;
    if (totalCollateralEl) totalCollateralEl.textContent = formatPrice(collateral);
    if (totalQuotedEl) totalQuotedEl.textContent = formatPrice(quotedFee);
    if (totalActualEl) totalActualEl.textContent = formatPrice(actualCost);
}

function getImportFeesTypeVolume(typeId) {
    const volumeMap = window.BLUEPRINT_DATA?.type_volumes || {};
    const numericTypeId = Number(typeId) || 0;
    const rawValue = volumeMap[numericTypeId] ?? volumeMap[String(numericTypeId)];
    const numericValue = Number(rawValue);
    if (Number.isFinite(numericValue) && numericValue > 0) {
        return numericValue;
    }
    return 0.01;
}

function initImportFees() {
    const routeSelect = document.getElementById('importFeesRouteSelect');
    const actualInput = getImportFeesActualInput();
    const autoQuoteInput = document.getElementById('shippingAutoPrice');

    if (autoQuoteInput) {
        bindCraftPriceInputFormatting(autoQuoteInput);
    }
    if (actualInput) {
        bindCraftPriceInputFormatting(actualInput);
    }

    if (routeSelect) {
        routeSelect.addEventListener('change', () => {
            importFeesActualCostDirty = false;
            if (!getSelectedImportFeesRoute()) {
                resetImportFeesState({ save: true });
                return;
            }
            resetImportFeesState();
            importFeesLoading = true;
            updateImportFeesDisplay();
            scheduleImportFeesRecalculation({ syncActual: true });
            scheduleCraftUiStateSave();
        });
    }

    if (actualInput) {
        actualInput.addEventListener('input', () => {
            importFeesActualCostDirty = true;
            updateImportFeesDisplay();
            scheduleCraftUiStateSave();
        });
    }

    const tbody = document.getElementById('financialItemsBody');
    if (tbody) {
        tbody.addEventListener('input', (e) => {
            const target = e.target;
            if (!(target instanceof Element) || target.closest('#shippingCostRow')) {
                return;
            }
            if (
                target.classList.contains('real-price')
                || target.classList.contains('fuzzwork-price')
                || target.classList.contains('sale-price-unit')
            ) {
                scheduleImportFeesRecalculation({ syncActual: false });
            }
        });

        const observer = new MutationObserver(() => {
            scheduleImportFeesRecalculation({ syncActual: false });
        });

        observer.observe(tbody, { childList: true, subtree: false });
    }

    updateImportFeesDisplay();
}

async function calculateImportFees() {
    const selectedRoute = getSelectedImportFeesRoute();
    const pricingId = Number(selectedRoute?.pricing_id || 0);
    if (!pricingId) {
        return null;
    }

    const tbody = document.getElementById('financialItemsBody');
    if (!tbody) {
        return null;
    }

    let totalVolume = 0;
    let totalCollateral = 0;
    const lineItems = [];

    const rows = tbody.querySelectorAll('tr[data-type-id]');
    rows.forEach(row => {
        if (row.id === 'finalProductRow' || row.classList.contains('final-product-row') || row.getAttribute('data-row-kind') === 'final_product') {
            return;
        }
        const qtyCell = row.querySelector('.craft-financial-qty-cell') || row.querySelector('[data-qty]');
        const fuzzworkPriceInput = row.querySelector('.fuzzwork-price');
        const realPriceInput = row.querySelector('.real-price');
        const typeId = Number(row.dataset.typeId || 0);

        if (qtyCell && typeId > 0) {
            const quantity = Number.parseInt(
                qtyCell.getAttribute('data-qty')
                || qtyCell.dataset?.qty
                || qtyCell.textContent.replace(/[^0-9]/g, ''),
                10
            ) || 0;
            const unitPrice = getCraftPriceInputValue(realPriceInput)
                || getCraftPriceInputValue(fuzzworkPriceInput);
            const volume = getImportFeesTypeVolume(typeId);
            const typeName = String(
                row.querySelector('.craft-planner-item-name')?.textContent
                || row.querySelector('td')?.textContent
                || `Type ${typeId}`
            ).trim();

            totalVolume += quantity * volume;
            totalCollateral += quantity * unitPrice;
            lineItems.push({
                type_id: typeId,
                type_name: typeName,
                quantity,
                unit_volume_m3: volume,
                unit_collateral_isk: unitPrice,
            });
        }
    });

    if (totalVolume <= 0) {
        return null;
    }

    try {
        const response = await fetch('/indy_hub/api/calculate-import-fees/', {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                'X-CSRFToken': getCookie('csrftoken'),
            },
            body: JSON.stringify({
                pricing_id: pricingId,
                total_volume_m3: totalVolume,
                total_collateral_isk: totalCollateral,
                line_items: lineItems,
            }),
        });

        const data = await response.json();

        if (data.route_exists) {
            return {
                freight_cost: data.freight_cost,
                route_name: data.route_name,
                pricing_id: data.pricing_id,
                issues: data.issues,
                contract_count: data.contract_count,
                contracts: Array.isArray(data.contracts) ? data.contracts : [],
                max_volume_m3: data.max_volume_m3,
                max_collateral_isk: data.max_collateral_isk,
                total_volume_m3: Number(data.total_volume_m3) || totalVolume,
                total_collateral_isk: Number(data.total_collateral_isk) || totalCollateral,
            };
        }
        return null;
    } catch (error) {
        console.error('Error calculating import fees:', error);
        return null;
    }
}

function updateImportFeesDisplay() {
    const statusCell = document.getElementById('shippingCostStatus');
    if (!statusCell) {
        return;
    }

    const selectedRoute = getSelectedImportFeesRoute();
    const routeLabel = String(importFeesCache?.route_name || selectedRoute?.route_name || '').trim();
    const actualCost = getImportFeesActualCost();

    setImportFeesAutoQuoteValue(importFeesCache?.freight_cost || 0);

    const statusLines = [];

    if (routeLabel) {
        statusLines.push(`<div class="fw-semibold">${escapeHtml(routeLabel)}</div>`);
    }
    if (importFeesCache && Number(importFeesCache.freight_cost) > 0) {
        statusLines.push(
            `<div class="text-muted">${escapeHtml(__('Auto quote'))}: ${escapeHtml(formatPrice(Number(importFeesCache.freight_cost) || 0))}</div>`
        );
    } else if (importFeesLoading && selectedRoute) {
        statusLines.push(`<div class="text-muted">${escapeHtml(__('Calculating shipping...'))}</div>`);
    } else if (selectedRoute) {
        statusLines.push(`<div class="text-muted">${escapeHtml(__('Shipping quote updates automatically.'))}</div>`);
    } else {
        statusLines.push(`<div class="text-muted">${escapeHtml(__('No shipping rate selected'))}</div>`);
    }

    if (importFeesActualCostDirty && actualCost !== null && actualCost > 0) {
        statusLines.push(`<div class="text-warning">${escapeHtml(__('Actual cost edited'))}</div>`);
    }

    if (importFeesCache && Array.isArray(importFeesCache.issues) && importFeesCache.issues.length > 0) {
        statusLines.push(`<div class="text-warning">${escapeHtml(importFeesCache.issues.join(', '))}</div>`);
    }

    statusCell.innerHTML = statusLines.join('');
    if (importFeesCache) {
        statusCell.title = `${__('Volume')}: ${formatNumber(Number(importFeesCache.total_volume_m3) || 0)} m3 | ${__('Collateral')}: ${formatPrice(Number(importFeesCache.total_collateral_isk) || 0)}`;
    } else {
        statusCell.removeAttribute('title');
    }

    renderShippingFeeBreakdown();
}

function scheduleImportFeesRecalculation({ syncActual = false } = {}) {
    if (syncActual) {
        window.importFeesRecalcSyncActual = true;
    }
    clearTimeout(window.importFeesRecalcTimeout);
    window.importFeesRecalcTimeout = setTimeout(() => {
        const shouldSyncActual = window.importFeesRecalcSyncActual === true;
        window.importFeesRecalcSyncActual = false;
        recalculateImportFeesIfNeeded({ syncActual: shouldSyncActual });
    }, 250);
}

async function recalculateImportFeesIfNeeded({ syncActual = false } = {}) {
    const selectedRoute = getSelectedImportFeesRoute();
    if (!selectedRoute) {
        resetImportFeesState({ save: true });
        return;
    }

    importFeesLoading = true;
    updateImportFeesDisplay();
    const fees = await calculateImportFees();
    importFeesLoading = false;
    importFeesCache = fees;

    if (fees && (syncActual || !importFeesActualCostDirty)) {
        setImportFeesActualCost(fees.freight_cost, { markDirty: false });
    }

    updateImportFeesDisplay();
    scheduleCraftUiStateSave();
}
// Initialize on load
document.addEventListener('DOMContentLoaded', () => {
    initImportFees();
});
