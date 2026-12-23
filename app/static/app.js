const state = {
  userId: 1,
  books: [],
  reservations: [],
  sockets: new Map(),
};

const bookGrid = document.querySelector("#bookGrid");
const reservationList = document.querySelector("#reservationList");
const searchInput = document.querySelector("#searchInput");
const userSelect = document.querySelector("#userSelect");
const bookDialog = document.querySelector("#bookDialog");
const bookForm = document.querySelector("#bookForm");
const toast = document.querySelector("#toast");

async function api(path, options = {}) {
  const response = await fetch(path, {
    ...options,
    headers: options.body ? { "Content-Type": "application/json", ...options.headers } : options.headers,
  });
  if (!response.ok) {
    const payload = await response.json().catch(() => ({}));
    throw new Error(payload.detail || "Có lỗi xảy ra");
  }
  return response.status === 204 ? null : response.json();
}

function showToast(message) {
  toast.textContent = message;
  toast.classList.add("visible");
  window.clearTimeout(showToast.timer);
  showToast.timer = window.setTimeout(() => toast.classList.remove("visible"), 2600);
}

function escapeHtml(value) {
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function coverColor(index) {
  return ["#557c65", "#a06f55", "#536f87", "#7e7558", "#8a6070"][index % 5];
}

async function loadUsers() {
  const users = await api("/users");
  userSelect.innerHTML = users.map((user) =>
    `<option value="${user.id}">${escapeHtml(user.name)}</option>`
  ).join("");
  if (users.length) {
    state.userId = users[0].id;
    const selected = users[0];
    document.querySelector("#profileAvatar").textContent = selected.name.charAt(0).toUpperCase();
  }
}

async function loadBooks() {
  const query = searchInput.value.trim();
  const path = query ? `/books?q=${encodeURIComponent(query)}&limit=100` : "/books?limit=100";
  state.books = await api(path);
  renderBooks();
}

function renderBooks() {
  document.querySelector("#bookCount").textContent = `${state.books.length} đầu sách`;
  document.querySelector("#statBooks").textContent = state.books.length;
  document.querySelector("#statAvailable").textContent = state.books.reduce((sum, book) => sum + book.available_copies, 0);
  if (!state.books.length) {
    bookGrid.innerHTML = `<div class="empty-state"><div><strong>Không tìm thấy sách</strong><br>Thử từ khóa khác.</div></div>`;
    return;
  }

  bookGrid.innerHTML = `
    <div class="book-table-header">
      <span>Đầu sách</span><span>Tác giả / ISBN</span><span>Tình trạng</span><span></span>
    </div>
    ${state.books.map((book) => `
      <article class="book-row">
        <div class="book-info">
          <div class="book-cover" style="--cover:${coverColor(book.id)}">
            <strong>${escapeHtml(book.title)}</strong>
          </div>
          <div>
            <h3>${escapeHtml(book.title)}</h3>
            <p>${escapeHtml(book.author)}</p>
          </div>
        </div>
        <div>
          <span class="isbn">${escapeHtml(book.isbn)}</span>
        </div>
        <span class="availability ${book.available_copies === 0 ? "empty" : ""}">
          ${book.available_copies > 0 ? `${book.available_copies} bản sẵn có` : "Hết bản"}
        </span>
        <button class="secondary-button" data-reserve="${book.id}" ${book.available_copies === 0 ? "disabled" : ""}>
          Đặt mượn
        </button>
      </article>
    `).join("")}
  `;
}

async function loadReservations() {
  state.reservations = await api(`/users/${state.userId}/reservations`);
  document.querySelector("#reservationCount").textContent = state.reservations.length;
  document.querySelector("#reservationSummary").textContent = `${state.reservations.length} yêu cầu`;
  document.querySelector("#statReservations").textContent = state.reservations.length;
  renderReservations();
  state.reservations.forEach((reservation) => watchReservation(reservation.id));
}

async function renderReservations() {
  if (!state.reservations.length) {
    reservationList.innerHTML = `<div class="empty-state"><div><strong>Chưa có yêu cầu mượn</strong><br>Chọn một cuốn sách ở mục Khám phá.</div></div>`;
    return;
  }

  const bookById = new Map(state.books.map((book) => [book.id, book]));
  reservationList.innerHTML = `
    <div class="reservation-table-header">
      <span>Mã</span><span>Đầu sách</span><span>Trạng thái</span><span>Thời gian</span><span></span>
    </div>
    ${state.reservations.map((reservation) => {
      const book = bookById.get(reservation.book_id);
      const title = book ? book.title : `Sách #${reservation.book_id}`;
      const author = book ? book.author : "Dữ liệu đang đồng bộ";
      const canBorrow = reservation.status === "Reserved";
      const canReturn = reservation.status === "Borrowed";
      const date = new Date(reservation.created_at).toLocaleDateString("vi-VN");

      return `
        <article class="reservation-row" data-reservation="${reservation.id}">
          <div class="reservation-id">#${reservation.id}</div>
          <div class="reservation-info">
            <strong>${escapeHtml(title)}</strong>
            <span>${escapeHtml(author)}</span>
          </div>
          <span class="status-badge status-${reservation.status}">${reservation.status}</span>
          <span class="created-at isbn">${date}</span>
          ${canBorrow
            ? `<button class="secondary-button" data-action="borrow" data-id="${reservation.id}">Xác nhận mượn</button>`
            : canReturn
              ? `<button class="secondary-button" data-action="return" data-id="${reservation.id}">Trả sách</button>`
              : `<span></span>`}
        </article>
      `;
    }).join("")}
  `;
}

async function reserveBook(bookId) {
  try {
    const reservation = await api("/reservations", {
      method: "POST",
      body: JSON.stringify({ user_id: state.userId, book_id: bookId }),
    });
    showToast(`Đã gửi yêu cầu #${reservation.id}`);
    await loadReservations();
  } catch (error) {
    showToast(error.message);
  }
}

async function changeReservation(action, reservationId) {
  try {
    await api(`/reservations/${reservationId}/${action}`, { method: "POST" });
    showToast(action === "borrow" ? "Đã ghi nhận mượn sách" : "Đã ghi nhận trả sách");
    await Promise.all([loadReservations(), loadBooks()]);
  } catch (error) {
    showToast(error.message);
  }
}

function watchReservation(reservationId) {
  if (state.sockets.has(reservationId)) return;
  const protocol = location.protocol === "https:" ? "wss:" : "ws:";
  const socket = new WebSocket(`${protocol}//${location.host}/ws/reservations/${reservationId}`);

  socket.onmessage = (event) => {
    const update = JSON.parse(event.data);
    const index = state.reservations.findIndex((item) => item.id === update.reservation_id);
    if (index >= 0) {
      state.reservations[index].status = update.status;
      renderReservations();
      loadBooks();
      document.querySelector("#reservationCount").textContent = state.reservations.length;
    }
  };

  socket.onclose = () => state.sockets.delete(reservationId);
  state.sockets.set(reservationId, socket);
}

document.querySelectorAll(".nav-item").forEach((item) => {
  item.addEventListener("click", () => {
    document.querySelectorAll(".nav-item").forEach((nav) => nav.classList.remove("active"));
    item.classList.add("active");
    const section = item.dataset.section;
    document.querySelector("#catalogSection").classList.toggle("hidden", section !== "catalog");
    document.querySelector("#reservationsSection").classList.toggle("hidden", section !== "reservations");
    document.querySelector("#pageTitle").textContent = section === "catalog" ? "Tổng quan thư viện" : "Yêu cầu mượn";
    document.querySelector("#breadcrumb").textContent = section === "catalog"
      ? "HỆ THỐNG / TỔNG QUAN"
      : "HỆ THỐNG / YÊU CẦU MƯỢN";
  });
});

bookGrid.addEventListener("click", (event) => {
  const button = event.target.closest("[data-reserve]");
  if (button) reserveBook(Number(button.dataset.reserve));
});

reservationList.addEventListener("click", (event) => {
  const button = event.target.closest("[data-action]");
  if (button) changeReservation(button.dataset.action, Number(button.dataset.id));
});

userSelect.addEventListener("change", async () => {
  state.userId = Number(userSelect.value);
  state.sockets.forEach((socket) => socket.close());
  state.sockets.clear();
  await loadReservations();
});

searchInput.addEventListener("input", () => {
  window.clearTimeout(searchInput.timer);
  searchInput.timer = window.setTimeout(loadBooks, 300);
});

document.querySelector("#refreshButton").addEventListener("click", async () => {
  await Promise.all([loadBooks(), loadReservations()]);
  showToast("Đã làm mới dữ liệu");
});

document.querySelector("#addBookButton").addEventListener("click", () => bookDialog.showModal());
document.querySelectorAll("[data-close-dialog]").forEach((button) => {
  button.addEventListener("click", () => bookDialog.close());
});

bookForm.addEventListener("submit", async (event) => {
  event.preventDefault();
  const formData = new FormData(bookForm);
  const payload = {
    title: formData.get("title"),
    author: formData.get("author"),
    isbn: formData.get("isbn"),
    total_copies: Number(formData.get("total_copies")),
  };
  try {
    await api("/books", { method: "POST", body: JSON.stringify(payload) });
    bookDialog.close();
    bookForm.reset();
    document.querySelector("#bookFormError").textContent = "";
    await loadBooks();
    showToast("Đã thêm sách mới");
  } catch (error) {
    document.querySelector("#bookFormError").textContent = error.message;
  }
});

async function initialize() {
  try {
    await Promise.all([loadUsers(), loadBooks()]);
    await loadReservations();
  } catch (error) {
    showToast(error.message);
  }
}

initialize();
