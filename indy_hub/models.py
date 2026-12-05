# Standard Library
import random
from datetime import timedelta
from decimal import ROUND_CEILING, Decimal

# Django
from django.contrib.auth.models import User
from django.core.exceptions import ValidationError
from django.core.validators import MaxValueValidator, MinValueValidator
from django.db import models
from django.utils import timezone
from django.utils.translation import gettext_lazy as _
from django.utils.translation import ngettext

# Alliance Auth (External Libs)
from eve_sde.models import ItemType

from .utils.eve import (
    get_blueprint_product_type_id,
    get_type_name,
    is_reaction_blueprint,
)


def generate_order_reference():
    """Generate a random order reference like INDY-1234567890"""
    return f"INDY-{random.randint(1000000000, 9999999999)}"


def generate_reprocessing_reference():
    """Generate a random reprocessing request reference like REPROCESSING-1234567890."""
    return f"REPROCESSING-{random.randint(1000000000, 9999999999)}"


class BlueprintManager(models.Manager):
    """Manager for Blueprint operations (local only)"""

    pass


class IndustryJobManager(models.Manager):
    """Manager for Industry Job operations (local only)"""

    pass


class Blueprint(models.Model):
    class OwnerKind(models.TextChoices):
        CHARACTER = "character", _("Character-owned")
        CORPORATION = "corporation", _("Corporation-owned")

    class BPType(models.TextChoices):
        REACTION = "REACTION", "Reaction"
        ORIGINAL = "ORIGINAL", "Original"
        COPY = "COPY", "Copy"

    owner_user = models.ForeignKey(
        User, on_delete=models.CASCADE, related_name="blueprints"
    )
    character_id = models.BigIntegerField(blank=True, null=True)
    corporation_id = models.BigIntegerField(blank=True, null=True)
    corporation_name = models.CharField(max_length=255, blank=True)
    item_id = models.BigIntegerField(unique=True)
    blueprint_id = models.BigIntegerField(blank=True, null=True)
    type_id = models.IntegerField()
    location_id = models.BigIntegerField()
    location_name = models.CharField(max_length=255, blank=True)
    location_flag = models.CharField(max_length=50)
    quantity = models.IntegerField()
    owner_kind = models.CharField(
        max_length=16,
        choices=OwnerKind.choices,
        default=OwnerKind.CHARACTER,
    )
    bp_type = models.CharField(
        max_length=16,
        choices=BPType.choices,
        default=BPType.ORIGINAL,
    )
    time_efficiency = models.IntegerField(default=0)
    material_efficiency = models.IntegerField(default=0)
    runs = models.IntegerField(default=0)
    character_name = models.CharField(max_length=255, blank=True)
    type_name = models.CharField(max_length=255, blank=True)
    last_updated = models.DateTimeField(auto_now=True)
    created_at = models.DateTimeField(auto_now_add=True)
    objects = BlueprintManager()

    class Meta:
        verbose_name = "Blueprint"
        verbose_name_plural = "Blueprints"
        db_table = "indy_hub_indyblueprint"
        indexes = [
            models.Index(
                fields=["character_id", "type_id"],
                name="indy_hub_bl_charact_bfe16f_idx",
            ),
            models.Index(
                fields=["owner_user", "last_updated"],
                name="indy_hub_bl_owner_u_47cf92_idx",
            ),
            models.Index(
                fields=["owner_kind", "corporation_id", "type_id"],
                name="indy_hub_bl_corp_scope_idx",
            ),
        ]
        permissions = [
            ("can_access_indy_hub", "can access Indy_Hub"),
            (
                "can_manage_corp_bp_requests",
                "can admin Corp",
            ),
            (
                "can_manage_material_hub",
                "can admin MatExchange",
            ),
            (
                "can_manage_capital_orders",
                "can admin CapitalOrders",
            ),
            (
                "can_build_capital_orders",
                "can build CapitalOrders",
            ),
            (
                "can_access_loot_splitter",
                "can access Loot Splitter",
            ),
        ]
        default_permissions = ()  # Disable Django's add/change/delete/view permissions

    def __str__(self):
        if self.is_corporate:
            anchor = self.corporation_name or str(self.corporation_id) or "corp"
        else:
            anchor = self.character_name or str(self.character_id) or "character"
        return f"{self.display_name} @ {anchor}"

    @property
    def display_name(self) -> str:
        """Human-readable name of the blueprint, falling back to ID string."""
        if self.type_name and self.type_name != str(self.type_id):
            return self.type_name
        return get_type_name(self.type_id)

    @property
    def is_original(self):
        return self.bp_type == self.BPType.ORIGINAL

    @property
    def is_copy(self):
        return self.bp_type in {self.BPType.COPY, "STACK"}

    @property
    def is_reaction(self):
        return self.bp_type == self.BPType.REACTION

    @property
    def is_corporate(self) -> bool:
        return self.owner_kind == self.OwnerKind.CORPORATION

    @property
    def quantity_display(self):
        """Human-readable quantity display"""
        if self.is_reaction:
            return "Reaction"
        if self.is_original:
            return "Original"
        if self.is_copy:
            runs = self.runs or 0
            return f"Copy ({runs} runs)" if runs else "Copy"
        return "Unknown"

    @property
    def product_type_id(self):
        """
        Attempts to determine the product type ID from blueprint type ID.
        For most blueprints in EVE: product_id = blueprint_id - 1
        Returns the type_id to use for icon display.
        """
        try:
            # Most blueprints follow the pattern: blueprint_type_id = product_type_id + 1
            potential_product_id = self.type_id - 1

            # Basic validation - product IDs should be positive
            if potential_product_id > 0:
                return potential_product_id
            else:
                # If calculation gives invalid result, return blueprint type_id
                return self.type_id
        except (TypeError, ValueError):
            # Fallback to blueprint type_id if calculation fails
            return self.type_id

    @property
    def icon_type_id(self):
        """
        Returns the type ID to use for displaying the blueprint icon.
        Uses product type ID when possible, falls back to blueprint type ID.
        """
        return self.product_type_id

    @property
    def me_progress_percentage(self):
        """Returns ME progress as percentage (0-100) for progress bar"""
        return int(min(100, (self.material_efficiency / 10.0) * 100))

    @property
    def te_progress_percentage(self):
        """Returns TE progress as percentage (0-100) for progress bar"""
        return int(min(100, (self.time_efficiency / 20.0) * 100))

    @classmethod
    def classify_bp_type(
        cls,
        *,
        quantity: int | None,
        type_name: str | None,
        type_id: int | None,
        runs: int | None = None,
    ) -> str:
        if type_id and is_reaction_blueprint(type_id):
            return cls.BPType.REACTION

        name = (type_name or "").lower()
        if "formula" in name or "reaction" in name:
            return cls.BPType.REACTION

        if quantity == -1 and runs == -1:
            return cls.BPType.ORIGINAL
        if quantity == -2:
            return cls.BPType.COPY
        if quantity == -1:
            return cls.BPType.ORIGINAL
        if (quantity or 0) > 0:
            return cls.BPType.COPY
        if (runs or 0) > 0:
            return cls.BPType.COPY
        if runs == -1:
            return cls.BPType.ORIGINAL

        return cls.BPType.ORIGINAL

    def save(self, *args, **kwargs):
        self.bp_type = self.classify_bp_type(
            quantity=self.quantity,
            type_name=self.type_name,
            type_id=self.type_id,
            runs=self.runs,
        )
        if self.bp_type == "STACK":
            self.bp_type = self.BPType.COPY
        super().save(*args, **kwargs)


class IndustryJob(models.Model):
    owner_user = models.ForeignKey(
        User, on_delete=models.CASCADE, related_name="industry_jobs"
    )
    character_id = models.BigIntegerField(blank=True, null=True)
    corporation_id = models.BigIntegerField(blank=True, null=True)
    corporation_name = models.CharField(max_length=255, blank=True)
    owner_kind = models.CharField(
        max_length=16,
        choices=Blueprint.OwnerKind.choices,
        default=Blueprint.OwnerKind.CHARACTER,
    )
    job_id = models.IntegerField(unique=True)
    installer_id = models.IntegerField()
    station_id = models.BigIntegerField(blank=True, null=True)
    location_name = models.CharField(max_length=255, blank=True)
    activity_id = models.IntegerField()
    blueprint_id = models.BigIntegerField()
    blueprint_type_id = models.IntegerField()
    runs = models.IntegerField()
    cost = models.DecimalField(max_digits=20, decimal_places=2, blank=True, null=True)
    licensed_runs = models.IntegerField(blank=True, null=True)
    probability = models.FloatField(blank=True, null=True)
    product_type_id = models.IntegerField(blank=True, null=True)
    status = models.CharField(max_length=20)
    duration = models.IntegerField()
    start_date = models.DateTimeField()
    end_date = models.DateTimeField()
    pause_date = models.DateTimeField(blank=True, null=True)
    completed_date = models.DateTimeField(blank=True, null=True)
    completed_character_id = models.IntegerField(blank=True, null=True)
    successful_runs = models.IntegerField(blank=True, null=True)
    job_completed_notified = models.BooleanField(default=False)
    # Cached names for admin display
    activity_name = models.CharField(max_length=100, blank=True)
    blueprint_type_name = models.CharField(max_length=255, blank=True)
    product_type_name = models.CharField(max_length=255, blank=True)
    character_name = models.CharField(max_length=255, blank=True)
    last_updated = models.DateTimeField(auto_now=True)
    created_at = models.DateTimeField(auto_now_add=True)
    objects = IndustryJobManager()

    class Meta:
        verbose_name = "Industry Job"
        verbose_name_plural = "Industry Jobs"
        indexes = [
            models.Index(
                fields=["character_id", "status"], name="indy_hub_in_charact_9ec4da_idx"
            ),
            models.Index(
                fields=["owner_user", "start_date"],
                name="indy_hub_in_owner_u_b59db7_idx",
            ),
            models.Index(
                fields=["activity_id", "status"], name="indy_hub_in_activit_8408d4_idx"
            ),
            models.Index(
                fields=["owner_kind", "corporation_id", "status"],
                name="indy_hub_in_corp_scope_idx",
            ),
        ]
        default_permissions = ()

    def __str__(self):
        if self.owner_kind == Blueprint.OwnerKind.CORPORATION:
            anchor = self.corporation_name or self.corporation_id or "corp"
        else:
            anchor = self.character_name or self.character_id or "character"
        return f"Job {self.job_id} ({self.status}) for {anchor}"

    @property
    def is_active(self):
        # Active only if status is active and end_date is in the future
        return (
            self.status == "active" and self.end_date and self.end_date > timezone.now()
        )

    @property
    def is_completed(self):
        # Completed when status flags delivered/ready or if end_date has passed
        if self.status in ["delivered", "ready"]:
            return True
        # treat overdue active jobs as completed
        return self.end_date and self.end_date <= timezone.now()

    @property
    def display_end_date(self):
        date_value = self.completed_date or self.end_date
        if date_value:
            return timezone.localtime(date_value).strftime("%Y-%m-%d %H:%M")
        return "Completed" if self.is_completed else ""

    @property
    def progress_percent(self):
        """Compute job progress percentage based on start and end dates."""
        if self.is_completed:
            return 100
        if self.start_date and self.end_date:
            total = (self.end_date - self.start_date).total_seconds()
            if total <= 0:
                return 100
            elapsed = (timezone.now() - self.start_date).total_seconds()
            percent = (elapsed / total) * 100
            return int(max(0, min(100, percent)))
        return 0

    @property
    def display_eta(self):
        """Return formatted remaining time or Completed for jobs."""
        if self.is_completed:
            return _("Completed")
        if not self.end_date:
            return ""

        now = timezone.now()
        if self.end_date > now:
            remaining = self.end_date - now
            total_seconds = int(remaining.total_seconds())

            weeks, remainder = divmod(total_seconds, 7 * 24 * 3600)
            days, remainder = divmod(remainder, 24 * 3600)
            hours, remainder = divmod(remainder, 3600)
            minutes, seconds = divmod(remainder, 60)

            parts: list[str] = []
            if weeks:
                parts.append(
                    ngettext("%(count)d week", "%(count)d weeks", weeks)
                    % {"count": weeks}
                )
            if days:
                parts.append(
                    ngettext("%(count)d day", "%(count)d days", days) % {"count": days}
                )
            if hours:
                parts.append(
                    ngettext("%(count)d hour", "%(count)d hours", hours)
                    % {"count": hours}
                )
            if minutes:
                parts.append(
                    ngettext(
                        "%(count)d minute",
                        "%(count)d minutes",
                        minutes,
                    )
                    % {"count": minutes}
                )
            if seconds and not (weeks or days or hours):
                parts.append(
                    ngettext(
                        "%(count)d second",
                        "%(count)d seconds",
                        seconds,
                    )
                    % {"count": seconds}
                )

            if not parts:
                parts.append(
                    ngettext(
                        "%(count)d second",
                        "%(count)d seconds",
                        seconds,
                    )
                    % {"count": seconds}
                )

            return ", ".join(parts)

        return _("Completed")

    @property
    def icon_url(self):
        """
        Returns the appropriate icon URL based on the job activity.
        """
        size = 32  # Default icon size for jobs

        # Copying jobs always show the resulting blueprint copy image when possible
        if self.activity_id == 5:
            copy_type_id = self.product_type_id or self.blueprint_type_id
            return f"https://images.evetech.net/types/{copy_type_id}/bpc?size={size}"

        # When blueprint and product IDs match, prefer the blueprint original artwork
        if self.product_type_id and self.blueprint_type_id == self.product_type_id:
            return (
                "https://images.evetech.net/types/"
                f"{self.product_type_id}/bp?size={size}"
            )

        # Otherwise favour the product icon if available
        if self.product_type_id:
            return (
                "https://images.evetech.net/types/"
                f"{self.product_type_id}/icon?size={size}"
            )

        # Fallback for missing product IDs – display the blueprint artwork
        return (
            "https://images.evetech.net/types/"
            f"{self.blueprint_type_id}/bp?size={size}"
        )


class IndustrySkillSnapshot(models.Model):
    owner_user = models.ForeignKey(
        User, on_delete=models.CASCADE, related_name="industry_skill_snapshots"
    )
    character_id = models.BigIntegerField(unique=True)
    skill_levels = models.JSONField(default=dict, blank=True)
    mass_production_level = models.PositiveSmallIntegerField(default=0)
    advanced_mass_production_level = models.PositiveSmallIntegerField(default=0)
    laboratory_operation_level = models.PositiveSmallIntegerField(default=0)
    advanced_laboratory_operation_level = models.PositiveSmallIntegerField(default=0)
    mass_reactions_level = models.PositiveSmallIntegerField(default=0)
    advanced_mass_reactions_level = models.PositiveSmallIntegerField(default=0)
    trained_mass_production_level = models.PositiveSmallIntegerField(default=0)
    trained_advanced_mass_production_level = models.PositiveSmallIntegerField(default=0)
    trained_laboratory_operation_level = models.PositiveSmallIntegerField(default=0)
    trained_advanced_laboratory_operation_level = models.PositiveSmallIntegerField(
        default=0
    )
    trained_mass_reactions_level = models.PositiveSmallIntegerField(default=0)
    trained_advanced_mass_reactions_level = models.PositiveSmallIntegerField(default=0)
    last_updated = models.DateTimeField(auto_now=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        verbose_name = "Industry Skill Snapshot"
        verbose_name_plural = "Industry Skill Snapshots"
        indexes = [
            models.Index(
                fields=["owner_user", "character_id"],
                name="indy_hub_skill_user_char_idx",
            ),
        ]
        default_permissions = ()

    def __str__(self) -> str:
        return f"Skills for {self.character_id}"

    @property
    def manufacturing_slots(self) -> int:
        return min(
            10, 1 + self.mass_production_level + self.advanced_mass_production_level
        )

    @property
    def research_slots(self) -> int:
        return (
            1
            + self.laboratory_operation_level
            + self.advanced_laboratory_operation_level
        )

    @property
    def reaction_slots(self) -> int:
        return min(
            10, 1 + self.mass_reactions_level + self.advanced_mass_reactions_level
        )

    def get_active_skill_level(self, skill_type_id: int) -> int:
        entry = (self.skill_levels or {}).get(str(int(skill_type_id)))
        if isinstance(entry, dict):
            return int(entry.get("active") or entry.get("trained") or 0)
        return int(entry or 0)

    @property
    def progress_percent(self):
        """Compute job progress percentage based on start and end dates"""
        if self.start_date and self.end_date:
            total = (self.end_date - self.start_date).total_seconds()
            if total <= 0:
                return 100
            elapsed = (timezone.now() - self.start_date).total_seconds()
            percent = (elapsed / total) * 100
            return int(max(0, min(100, percent)))
        return 0

    @property
    def display_eta(self):
        """Return formatted remaining time or Completed for jobs"""
        if not self.end_date:
            return ""

        now = timezone.now()
        if self.end_date > now:
            remaining = self.end_date - now
            total_seconds = int(remaining.total_seconds())

            weeks, remainder = divmod(total_seconds, 7 * 24 * 3600)
            days, remainder = divmod(remainder, 24 * 3600)
            hours, remainder = divmod(remainder, 3600)
            minutes, seconds = divmod(remainder, 60)

            parts: list[str] = []
            if weeks:
                parts.append(
                    ngettext("%(count)d week", "%(count)d weeks", weeks)
                    % {"count": weeks}
                )
            if days:
                parts.append(
                    ngettext("%(count)d day", "%(count)d days", days) % {"count": days}
                )
            if hours:
                parts.append(
                    ngettext("%(count)d hour", "%(count)d hours", hours)
                    % {"count": hours}
                )
            if minutes:
                parts.append(
                    ngettext(
                        "%(count)d minute",
                        "%(count)d minutes",
                        minutes,
                    )
                    % {"count": minutes}
                )
            if seconds and not (weeks or days or hours):
                parts.append(
                    ngettext(
                        "%(count)d second",
                        "%(count)d seconds",
                        seconds,
                    )
                    % {"count": seconds}
                )

            if not parts:
                parts.append(
                    ngettext(
                        "%(count)d second",
                        "%(count)d seconds",
                        seconds,
                    )
                    % {"count": seconds}
                )

            return ", ".join(parts)

        return _("Completed")


class CharacterRoles(models.Model):
    owner_user = models.ForeignKey(
        User, on_delete=models.CASCADE, related_name="character_roles"
    )
    character_id = models.BigIntegerField(unique=True)
    corporation_id = models.BigIntegerField(blank=True, null=True)
    roles = models.JSONField(default=list, blank=True)
    roles_at_hq = models.JSONField(default=list, blank=True)
    roles_at_base = models.JSONField(default=list, blank=True)
    roles_at_other = models.JSONField(default=list, blank=True)
    last_updated = models.DateTimeField(auto_now=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        verbose_name = "Character Roles"
        verbose_name_plural = "Character Roles"
        indexes = [
            models.Index(
                fields=["owner_user", "character_id"],
                name="indy_hub_roles_user_char_idx",
            ),
            models.Index(
                fields=["corporation_id"],
                name="indy_hub_roles_corp_idx",
            ),
            models.Index(
                fields=["last_updated"],
                name="indy_hub_roles_updated_idx",
            ),
        ]
        default_permissions = ()

    def __str__(self) -> str:
        return f"Roles for {self.character_id}"


class CharacterOnlineStatus(models.Model):
    owner_user = models.ForeignKey(
        User, on_delete=models.CASCADE, related_name="character_online_statuses"
    )
    character_id = models.BigIntegerField(unique=True)
    online = models.BooleanField(default=False)
    last_login = models.DateTimeField(blank=True, null=True)
    last_logout = models.DateTimeField(blank=True, null=True)
    logins = models.IntegerField(blank=True, null=True)
    last_updated = models.DateTimeField(auto_now=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        verbose_name = "Character Online Status"
        verbose_name_plural = "Character Online Statuses"
        indexes = [
            models.Index(
                fields=["owner_user", "character_id"],
                name="indy_hub_online_user_char_idx",
            ),
            models.Index(
                fields=["character_id"],
                name="indy_hub_online_char_idx",
            ),
            models.Index(
                fields=["last_login"],
                name="indy_hub_online_last_login_idx",
            ),
            models.Index(
                fields=["last_updated"],
                name="indy_hub_online_updated_idx",
            ),
        ]
        default_permissions = ()

    def __str__(self) -> str:
        return f"Online status for {self.character_id}"


class BlueprintCopyRequest(models.Model):
    # Blueprint identity (anonymized, deduped by type_id, ME, TE)
    type_id = models.IntegerField()
    material_efficiency = models.IntegerField()
    time_efficiency = models.IntegerField()
    requested_by = models.ForeignKey(
        User, on_delete=models.CASCADE, related_name="bp_copy_requests"
    )
    runs_requested = models.IntegerField(default=1)
    copies_requested = models.IntegerField(default=1)
    created_at = models.DateTimeField(auto_now_add=True)
    fulfilled = models.BooleanField(default=False)
    fulfilled_at = models.DateTimeField(null=True, blank=True)
    fulfilled_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="bp_copy_requests_fulfilled",
    )
    delivered = models.BooleanField(default=False)
    delivered_at = models.DateTimeField(null=True, blank=True)
    # No direct link to owner(s) to preserve anonymity

    class Meta:
        default_permissions = ()
        indexes = [
            models.Index(
                fields=(
                    "type_id",
                    "material_efficiency",
                    "time_efficiency",
                    "fulfilled",
                ),
                name="indy_copy_req_lookup",
            ),
            models.Index(
                fields=("requested_by", "fulfilled"),
                name="indy_copy_req_user_state",
            ),
        ]

    def __str__(self):
        return f"Copy request: {self.display_name} ME{self.material_efficiency} TE{self.time_efficiency} by {self.requested_by.username}"

    @property
    def display_name(self) -> str:
        """Human-readable name of the requested blueprint."""
        return get_type_name(self.type_id)


class BlueprintCopyOffer(models.Model):
    request = models.ForeignKey(
        "BlueprintCopyRequest", on_delete=models.CASCADE, related_name="offers"
    )
    owner = models.ForeignKey(
        User, on_delete=models.CASCADE, related_name="bp_copy_offers"
    )
    status = models.CharField(
        max_length=16,
        choices=[
            ("accepted", "Accepted"),
            ("conditional", "Conditional"),
            ("rejected", "Rejected"),
        ],
    )
    message = models.TextField(blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    accepted_by_buyer = models.BooleanField(default=False)
    accepted_at = models.DateTimeField(null=True, blank=True)
    accepted_by_seller = models.BooleanField(default=False)
    source_scope = models.CharField(
        max_length=16,
        choices=[
            ("personal", "Personal"),
            ("corporation", "Corporation"),
        ],
        blank=True,
        null=True,
    )

    class Meta:
        unique_together = ("request", "owner")
        default_permissions = ()

    def ensure_chat(self):
        """Return (and create if needed) the chat associated with this offer."""
        chat, created = BlueprintCopyChat.objects.get_or_create(
            offer=self,
            defaults={
                "request": self.request,
                "buyer": self.request.requested_by,
                "seller": self.owner,
            },
        )
        if not created and not chat.is_open:
            chat.reopen()
        return chat


class BlueprintCopyChat(models.Model):
    class CloseReason(models.TextChoices):
        REQUEST_WITHDRAWN = "request_closed", "Request closed"
        OFFER_ACCEPTED = "offer_accepted", "Offer accepted"
        OFFER_REJECTED = "offer_rejected", "Offer rejected"
        EXPIRED = "expired", "Expired"
        MANUAL = "manual", "Closed"
        REOPENED = "reopened", "Reopened"

    request = models.ForeignKey(
        BlueprintCopyRequest,
        on_delete=models.CASCADE,
        related_name="chats",
    )
    offer = models.OneToOneField(
        BlueprintCopyOffer,
        on_delete=models.CASCADE,
        related_name="chat",
    )
    buyer = models.ForeignKey(
        User,
        on_delete=models.CASCADE,
        related_name="bp_copy_chats_as_buyer",
    )
    seller = models.ForeignKey(
        User,
        on_delete=models.CASCADE,
        related_name="bp_copy_chats_as_seller",
    )
    is_open = models.BooleanField(default=True)
    closed_reason = models.CharField(max_length=32, blank=True)
    closed_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    last_message_at = models.DateTimeField(null=True, blank=True)
    last_message_role = models.CharField(max_length=16, blank=True, null=True)
    buyer_last_seen_at = models.DateTimeField(null=True, blank=True)
    seller_last_seen_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        default_permissions = ()
        indexes = [
            models.Index(fields=["request_id", "is_open"], name="bp_copy_chat_state"),
            models.Index(fields=["buyer_id"], name="bp_copy_chat_buyer"),
            models.Index(fields=["seller_id"], name="bp_copy_chat_seller"),
        ]

    def __str__(self):
        return f"Chat for request {self.request_id} / offer {self.offer_id}"

    def role_for(self, user: User) -> str | None:
        if user.id == self.buyer_id:
            return "buyer"
        if user.id == self.seller_id:
            return "seller"
        return None

    def close(self, *, reason: str) -> None:
        if not self.is_open:
            if reason and reason != self.closed_reason:
                self.closed_reason = reason
                self.save(update_fields=["closed_reason", "updated_at"])
            return
        self.is_open = False
        self.closed_reason = reason
        self.closed_at = timezone.now()
        self.save(update_fields=["is_open", "closed_reason", "closed_at", "updated_at"])

    def reopen(self, *, reason: str | None = "") -> None:
        updates = {}
        if not self.is_open:
            self.is_open = True
            updates["is_open"] = True
        if reason is not None:
            self.closed_reason = reason
            updates["closed_reason"] = reason
        self.closed_at = None
        updates["closed_at"] = None
        if updates:
            update_fields = list(updates.keys())
            update_fields.append("updated_at")
            self.save(update_fields=update_fields)

    def register_message(self, *, sender_role: str | None = None) -> None:
        now = timezone.now()
        updates = {"last_message_at": now, "updated_at": now}
        self.last_message_at = now
        self.updated_at = now

        if sender_role:
            updates["last_message_role"] = sender_role
            self.last_message_role = sender_role
            if sender_role == BlueprintCopyMessage.SenderRole.BUYER:
                updates["buyer_last_seen_at"] = now
                self.buyer_last_seen_at = now
            elif sender_role == BlueprintCopyMessage.SenderRole.SELLER:
                updates["seller_last_seen_at"] = now
                self.seller_last_seen_at = now

        self.save(update_fields=list(updates.keys()))

    def mark_seen(self, role: str, *, force: bool = False) -> None:
        if role not in {"buyer", "seller"}:
            return

        field = "buyer_last_seen_at" if role == "buyer" else "seller_last_seen_at"
        last_seen = getattr(self, field)
        target_timestamp = self.last_message_at

        if force:
            now = timezone.now()
            setattr(self, field, now)
            self.save(update_fields=[field, "updated_at"])
            return

        if not target_timestamp:
            if not last_seen:
                now = timezone.now()
                setattr(self, field, now)
                self.save(update_fields=[field, "updated_at"])
            return

        if self.last_message_role in {
            None,
            "",
            role,
            BlueprintCopyMessage.SenderRole.SYSTEM,
        }:
            if not last_seen:
                now = timezone.now()
                setattr(self, field, now)
                self.save(update_fields=[field, "updated_at"])
            return

        if last_seen and last_seen >= target_timestamp:
            return

        now = timezone.now()
        setattr(self, field, now)
        self.save(update_fields=[field, "updated_at"])

    def has_unread_for(self, role: str) -> bool:
        if role not in {"buyer", "seller"}:
            return False

        if not self.last_message_at:
            return False

        if self.last_message_role in {
            None,
            "",
            role,
            BlueprintCopyMessage.SenderRole.SYSTEM,
        }:
            return False

        last_seen = (
            self.buyer_last_seen_at if role == "buyer" else self.seller_last_seen_at
        )
        if not last_seen:
            return True
        return last_seen < self.last_message_at


class BlueprintCopyMessage(models.Model):
    class SenderRole(models.TextChoices):
        BUYER = "buyer", "Buyer"
        SELLER = "seller", "Builder"
        SYSTEM = "system", "System"

    chat = models.ForeignKey(
        BlueprintCopyChat,
        on_delete=models.CASCADE,
        related_name="messages",
    )
    sender = models.ForeignKey(
        User,
        on_delete=models.CASCADE,
        related_name="bp_copy_messages",
        null=True,
        blank=True,
    )
    sender_role = models.CharField(
        max_length=16,
        choices=SenderRole.choices,
    )
    content = models.TextField()
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        default_permissions = ()
        ordering = ["created_at", "id"]
        indexes = [
            models.Index(fields=["chat_id", "created_at"], name="bp_copy_msg_chat"),
        ]

    def __str__(self):
        return f"ChatMessage {self.id} in chat {self.chat_id}"

    def clean(self):
        super().clean()
        content = (self.content or "").strip()
        if not content:
            raise ValidationError("Message content cannot be empty.")
        if len(content) > 2000:
            raise ValidationError("Message content cannot exceed 2000 characters.")
        self.content = content


class UserOnboardingProgress(models.Model):
    user = models.OneToOneField(
        User,
        on_delete=models.CASCADE,
        related_name="indy_onboarding",
    )
    dismissed = models.BooleanField(default=False)
    manual_steps = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        default_permissions = ()
        verbose_name = _("Onboarding progress")
        verbose_name_plural = _("Onboarding progress")

    def __str__(self):
        return f"Onboarding for {self.user.username}"

    def mark_step(self, key: str, completed: bool) -> None:
        manual = self.manual_steps.copy()
        if completed:
            manual[key] = True
        else:
            manual.pop(key, None)
        self.manual_steps = manual


class CharacterSettings(models.Model):
    """
    Collect user preferences for job notifications and blueprint copy sharing.
    """

    SCOPE_NONE = "none"
    SCOPE_CORPORATION = "corporation"
    SCOPE_ALLIANCE = "alliance"
    SCOPE_EVERYONE = "everyone"
    COPY_SHARING_SCOPE_CHOICES = [
        (SCOPE_NONE, "None"),
        (SCOPE_CORPORATION, "Corporation"),
        (SCOPE_ALLIANCE, "Alliance"),
        (SCOPE_EVERYONE, "Everyone"),
    ]

    NOTIFY_DISABLED = "disabled"
    NOTIFY_IMMEDIATE = "immediate"
    NOTIFY_DAILY = "daily"
    NOTIFY_WEEKLY = "weekly"
    NOTIFY_MONTHLY = "monthly"
    NOTIFY_CUSTOM = "custom"
    NOTIFY_CUSTOM_HOURS = "custom_hours"

    JOB_NOTIFICATION_FREQUENCY_CHOICES = [
        (NOTIFY_DISABLED, "Disabled"),
        (NOTIFY_IMMEDIATE, "Immediate"),
        (NOTIFY_DAILY, "Daily digest"),
        (NOTIFY_WEEKLY, "Weekly digest"),
        (NOTIFY_MONTHLY, "Monthly digest"),
        (NOTIFY_CUSTOM, "Custom cadence"),
        (NOTIFY_CUSTOM_HOURS, "Hourly digest"),
    ]

    user = models.ForeignKey(User, on_delete=models.CASCADE)
    character_id = models.BigIntegerField()
    jobs_notify_completed = models.BooleanField(default=False)
    jobs_notify_frequency = models.CharField(
        max_length=20,
        choices=JOB_NOTIFICATION_FREQUENCY_CHOICES,
        default=NOTIFY_DISABLED,
    )
    jobs_notify_custom_days = models.PositiveSmallIntegerField(default=3)
    jobs_notify_custom_hours = models.PositiveSmallIntegerField(default=6)
    jobs_next_digest_at = models.DateTimeField(null=True, blank=True)
    jobs_last_digest_at = models.DateTimeField(null=True, blank=True)

    corp_jobs_notify_frequency = models.CharField(
        max_length=20,
        choices=JOB_NOTIFICATION_FREQUENCY_CHOICES,
        default=NOTIFY_DISABLED,
    )
    corp_jobs_notify_custom_days = models.PositiveSmallIntegerField(default=3)
    corp_jobs_notify_custom_hours = models.PositiveSmallIntegerField(default=6)
    corp_jobs_next_digest_at = models.DateTimeField(null=True, blank=True)
    corp_jobs_last_digest_at = models.DateTimeField(null=True, blank=True)
    allow_copy_requests = models.BooleanField(default=False)
    copy_sharing_scope = models.CharField(
        max_length=20,
        choices=COPY_SHARING_SCOPE_CHOICES,
        default=SCOPE_NONE,
    )
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Character setting")
        verbose_name_plural = _("Character settings")
        default_permissions = ()
        constraints = [
            models.UniqueConstraint(
                fields=["user", "character_id"],
                name="charsettings_user_char_uq",
            )
        ]
        indexes = [
            models.Index(
                fields=["user", "character_id"],
                name="charsettings_user_char_idx",
            )
        ]

    def __str__(self):
        return f"Settings for {self.user.username}#{self.character_id}"

    def set_copy_sharing_scope(self, scope):
        if scope not in dict(self.COPY_SHARING_SCOPE_CHOICES):
            raise ValueError(f"Invalid copy sharing scope: {scope}")
        self.copy_sharing_scope = scope
        self.allow_copy_requests = scope != self.SCOPE_NONE

    def set_job_notification_frequency(
        self,
        frequency: str,
        *,
        custom_days: int | None = None,
        custom_hours: int | None = None,
    ) -> None:
        valid = dict(self.JOB_NOTIFICATION_FREQUENCY_CHOICES)
        if frequency not in valid:
            raise ValueError(f"Invalid job notification frequency: {frequency}")
        self.jobs_notify_frequency = frequency
        if frequency == self.NOTIFY_DISABLED:
            self.jobs_notify_completed = False
            self.jobs_next_digest_at = None
        else:
            self.jobs_notify_completed = True

        if frequency == self.NOTIFY_CUSTOM:
            days_value = (
                custom_days if custom_days is not None else self.jobs_notify_custom_days
            )
            try:
                days_value = int(days_value)
            except (TypeError, ValueError):
                days_value = self.jobs_notify_custom_days or 1
            self.jobs_notify_custom_days = max(1, days_value)

        if frequency == self.NOTIFY_CUSTOM_HOURS:
            hours_value = (
                custom_hours
                if custom_hours is not None
                else self.jobs_notify_custom_hours
            )
            try:
                hours_value = int(hours_value)
            except (TypeError, ValueError):
                hours_value = self.jobs_notify_custom_hours or 1
            self.jobs_notify_custom_hours = max(1, hours_value)

    def set_corp_job_notification_frequency(
        self,
        frequency: str,
        *,
        custom_days: int | None = None,
        custom_hours: int | None = None,
    ) -> None:
        valid = dict(self.JOB_NOTIFICATION_FREQUENCY_CHOICES)
        if frequency not in valid:
            raise ValueError(f"Invalid corp job notification frequency: {frequency}")

        self.corp_jobs_notify_frequency = frequency

        if frequency == self.NOTIFY_CUSTOM:
            days_value = (
                custom_days
                if custom_days is not None
                else self.corp_jobs_notify_custom_days
            )
            try:
                days_value = int(days_value)
            except (TypeError, ValueError):
                days_value = self.corp_jobs_notify_custom_days or 1
            self.corp_jobs_notify_custom_days = max(1, days_value)

        if frequency == self.NOTIFY_CUSTOM_HOURS:
            hours_value = (
                custom_hours
                if custom_hours is not None
                else self.corp_jobs_notify_custom_hours
            )
            try:
                hours_value = int(hours_value)
            except (TypeError, ValueError):
                hours_value = self.corp_jobs_notify_custom_hours or 1
            self.corp_jobs_notify_custom_hours = max(1, hours_value)

        if frequency in {
            self.NOTIFY_DAILY,
            self.NOTIFY_WEEKLY,
            self.NOTIFY_MONTHLY,
            self.NOTIFY_CUSTOM,
            self.NOTIFY_CUSTOM_HOURS,
        }:
            if not self.corp_jobs_next_digest_at or frequency in {
                self.NOTIFY_CUSTOM,
                self.NOTIFY_CUSTOM_HOURS,
            }:
                self.schedule_next_corp_digest(reference=timezone.now())
        else:
            self.corp_jobs_next_digest_at = None

    def compute_next_digest_for(
        self,
        *,
        frequency: str,
        custom_days: int | None = None,
        custom_hours: int | None = None,
        reference=None,
    ):
        if reference is None:
            reference = timezone.now()

        freq = frequency
        if freq in {self.NOTIFY_DISABLED, self.NOTIFY_IMMEDIATE}:
            return None

        if freq == self.NOTIFY_DAILY:
            delta = timedelta(days=1)
        elif freq == self.NOTIFY_WEEKLY:
            delta = timedelta(days=7)
        elif freq == self.NOTIFY_MONTHLY:
            delta = timedelta(days=30)
        elif freq == self.NOTIFY_CUSTOM_HOURS:
            hours_source = custom_hours if custom_hours is not None else 1
            try:
                hours_source = int(hours_source)
            except (TypeError, ValueError):
                hours_source = 1
            delta = timedelta(hours=max(1, hours_source))
        else:
            days_source = custom_days if custom_days is not None else 1
            try:
                days_source = int(days_source)
            except (TypeError, ValueError):
                days_source = 1
            delta = timedelta(days=max(1, days_source))

        return reference + delta

    def compute_next_digest(self, *, reference=None):
        return self.compute_next_digest_for(
            frequency=self.jobs_notify_frequency,
            custom_days=self.jobs_notify_custom_days,
            custom_hours=self.jobs_notify_custom_hours,
            reference=reference,
        )

    def compute_next_corp_digest(self, *, reference=None):
        return self.compute_next_digest_for(
            frequency=self.corp_jobs_notify_frequency,
            custom_days=self.corp_jobs_notify_custom_days,
            custom_hours=self.corp_jobs_notify_custom_hours,
            reference=reference,
        )

    def schedule_next_digest(self, *, reference=None) -> None:
        next_at = self.compute_next_digest(reference=reference)
        self.jobs_next_digest_at = next_at

    def schedule_next_corp_digest(self, *, reference=None) -> None:
        next_at = self.compute_next_corp_digest(reference=reference)
        self.corp_jobs_next_digest_at = next_at

    def save(self, *args, **kwargs):
        if (
            self.jobs_notify_completed
            and self.jobs_notify_frequency == self.NOTIFY_DISABLED
        ):
            self.jobs_notify_frequency = self.NOTIFY_IMMEDIATE

        if self.jobs_notify_frequency == self.NOTIFY_DISABLED:
            self.jobs_notify_completed = False
            self.jobs_next_digest_at = None
        elif self.jobs_notify_frequency:
            self.jobs_notify_completed = True
            if (
                self.jobs_notify_frequency != self.NOTIFY_IMMEDIATE
                and not self.jobs_next_digest_at
            ):
                self.schedule_next_digest()
        super().save(*args, **kwargs)


class JobNotificationDigestEntry(models.Model):
    """Queued job notifications awaiting digest dispatch."""

    SCOPE_PERSONAL = "personal"
    SCOPE_CORPORATION = "corporation"
    SCOPE_CHOICES = [
        (SCOPE_PERSONAL, "Personal"),
        (SCOPE_CORPORATION, "Corporation"),
    ]

    user = models.ForeignKey(
        User,
        on_delete=models.CASCADE,
        related_name="indy_job_notification_entries",
    )
    scope = models.CharField(
        max_length=16,
        choices=SCOPE_CHOICES,
        default=SCOPE_PERSONAL,
    )
    # For scope == SCOPE_CORPORATION, this identifies which corporation the
    # digest entry belongs to. For personal entries it is 0.
    # NOTE: kept non-null because MySQL allows multiple NULLs in UNIQUE indexes.
    corporation_id = models.BigIntegerField(default=0, db_index=True)
    job_id = models.BigIntegerField()
    payload = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)
    sent_at = models.DateTimeField(null=True, blank=True)

    class Meta:
        default_permissions = ()
        constraints = [
            models.UniqueConstraint(
                fields=["user", "job_id", "scope", "corporation_id"],
                name="job_digest_user_job_scope_corp_uq",
            )
        ]
        indexes = [
            models.Index(
                fields=["user", "sent_at"],
                name="job_digest_user_sent_idx",
            ),
        ]

    def __str__(self):
        status = "sent" if self.sent_at else "pending"
        return f"Job digest entry {self.job_id} for {self.user.username} ({status})"

    @property
    def is_sent(self) -> bool:
        return self.sent_at is not None

    def mark_sent(self) -> None:
        self.sent_at = timezone.now()


class CorporationSharingSetting(models.Model):
    """Stores per-corporation blueprint sharing preferences for a user."""

    user = models.ForeignKey(
        User,
        on_delete=models.CASCADE,
        related_name="indy_corporation_sharing",
    )
    corporation_id = models.BigIntegerField()
    corporation_name = models.CharField(max_length=255, blank=True)
    share_scope = models.CharField(
        max_length=20,
        choices=CharacterSettings.COPY_SHARING_SCOPE_CHOICES,
        default=CharacterSettings.SCOPE_NONE,
    )

    # Corporation job alerts preferences (per user, per corporation)
    corp_jobs_notify_frequency = models.CharField(
        max_length=20,
        choices=CharacterSettings.JOB_NOTIFICATION_FREQUENCY_CHOICES,
        default=CharacterSettings.NOTIFY_DISABLED,
    )
    corp_jobs_notify_custom_days = models.PositiveSmallIntegerField(default=3)
    corp_jobs_notify_custom_hours = models.PositiveSmallIntegerField(default=6)
    corp_jobs_next_digest_at = models.DateTimeField(null=True, blank=True)
    corp_jobs_last_digest_at = models.DateTimeField(null=True, blank=True)

    allow_copy_requests = models.BooleanField(default=False)
    authorized_characters = models.JSONField(default=list, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        default_permissions = ()
        constraints = [
            models.UniqueConstraint(
                fields=["user", "corporation_id"],
                name="corp_sharing_user_corp_uq",
            )
        ]
        indexes = [
            models.Index(
                fields=["user", "corporation_id"],
                name="corp_sharing_user_corp_idx",
            ),
            models.Index(
                fields=["user", "share_scope"],
                name="corp_sharing_user_scope_idx",
            ),
        ]

    def __str__(self):
        corp_display = self.corporation_name or str(self.corporation_id)
        scope_labels = dict(CharacterSettings.COPY_SHARING_SCOPE_CHOICES)
        scope_display = scope_labels.get(self.share_scope, self.share_scope)
        return f"{self.user.username} -> {corp_display} [{scope_display}]"

    def set_share_scope(self, scope: str) -> None:
        if scope not in dict(CharacterSettings.COPY_SHARING_SCOPE_CHOICES):
            raise ValueError(f"Invalid copy sharing scope: {scope}")
        self.share_scope = scope
        self.allow_copy_requests = scope != CharacterSettings.SCOPE_NONE

    def set_authorized_characters(self, character_ids) -> None:
        """Replace the manual authorization list with the provided character IDs."""

        normalized: list[int] = []
        for value in character_ids or []:
            try:
                normalized.append(int(value))
            except (TypeError, ValueError):
                continue
        unique_sorted = sorted(set(normalized))
        self.authorized_characters = unique_sorted

    def _normalized_authorized_characters(self) -> list[int]:
        normalized: list[int] = []
        for value in self.authorized_characters or []:
            try:
                normalized.append(int(value))
            except (TypeError, ValueError):
                continue
        return sorted(set(normalized))

    @property
    def authorized_character_ids(self) -> list[int]:
        return self._normalized_authorized_characters()

    @property
    def restricts_characters(self) -> bool:
        return bool(self._normalized_authorized_characters())

    def is_character_authorized(self, character_id: int | None) -> bool:
        allowed = self._normalized_authorized_characters()
        if not allowed:
            return True
        try:
            normalized = int(character_id)
        except (TypeError, ValueError):
            return False
        return normalized in allowed


class NotificationWebhook(models.Model):
    """Webhook configuration for Indy Hub notifications."""

    TYPE_MATERIAL_EXCHANGE = "material_exchange"
    TYPE_BLUEPRINT_SHARING = "blueprint_sharing"

    TYPE_CHOICES = [
        (TYPE_MATERIAL_EXCHANGE, "Buyback"),
        (TYPE_BLUEPRINT_SHARING, "Blueprint sharing"),
    ]

    name = models.CharField(max_length=120, blank=True)
    webhook_type = models.CharField(max_length=32, choices=TYPE_CHOICES)
    corporation_ids = models.JSONField(default=list, blank=True)
    corporation_names = models.JSONField(default=list, blank=True)
    webhook_url = models.URLField(max_length=500)
    ping_here = models.BooleanField(default=False)
    is_active = models.BooleanField(default=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = "Notification Webhook"
        verbose_name_plural = "Notification Webhooks"
        default_permissions = ()
        indexes = [
            models.Index(fields=["webhook_type"], name="indy_hub_webhook_type_idx"),
            models.Index(fields=["is_active"], name="indy_hub_webhook_active_idx"),
        ]

    def __str__(self):
        label = self.name or "Webhook"
        if self.webhook_type == self.TYPE_BLUEPRINT_SHARING:
            corp_label = ", ".join(self.corporation_names or []) or "(no corp)"
            return f"{label} - Blueprint sharing ({corp_label})"
        return f"{label} - Buyback"

    def clean(self):
        # Django
        from django.core.exceptions import NON_FIELD_ERRORS, ValidationError

        if self.webhook_type == self.TYPE_MATERIAL_EXCHANGE:
            if self.corporation_ids:
                raise ValidationError(
                    {
                        NON_FIELD_ERRORS: [
                            "Corporations must be empty for Buyback webhooks."
                        ]
                    }
                )
        elif self.webhook_type == self.TYPE_BLUEPRINT_SHARING:
            if not self.corporation_ids:
                raise ValidationError(
                    {
                        NON_FIELD_ERRORS: [
                            "At least one corporation is required for blueprint sharing webhooks."
                        ]
                    }
                )

    @classmethod
    def get_material_exchange_url(cls) -> str | None:
        return (
            cls.objects.filter(
                webhook_type=cls.TYPE_MATERIAL_EXCHANGE,
                is_active=True,
            )
            .values_list("webhook_url", flat=True)
            .first()
        )

    @classmethod
    def get_material_exchange_webhook(cls) -> "NotificationWebhook | None":
        return (
            cls.objects.filter(
                webhook_type=cls.TYPE_MATERIAL_EXCHANGE,
                is_active=True,
            )
            .only("webhook_url", "ping_here")
            .first()
        )

    @classmethod
    def get_blueprint_sharing_url(cls, corporation_id: int | None) -> str | None:
        if not corporation_id:
            return None
        return (
            cls.objects.filter(
                webhook_type=cls.TYPE_BLUEPRINT_SHARING,
                corporation_ids__contains=[corporation_id],
                is_active=True,
            )
            .values_list("webhook_url", flat=True)
            .first()
        )

    @classmethod
    def get_blueprint_sharing_urls(cls, corporation_id: int | None) -> list[str]:
        if not corporation_id:
            return []
        # Django
        from django.db import NotSupportedError

        try:
            return list(
                cls.objects.filter(
                    webhook_type=cls.TYPE_BLUEPRINT_SHARING,
                    corporation_ids__contains=[corporation_id],
                    is_active=True,
                ).values_list("webhook_url", flat=True)
            )
        except NotSupportedError:
            # Fallback for backends without JSON contains support (e.g. SQLite)
            urls: list[str] = []
            for webhook in cls.objects.filter(
                webhook_type=cls.TYPE_BLUEPRINT_SHARING,
                is_active=True,
            ):
                corp_ids = list(getattr(webhook, "corporation_ids", []) or [])
                if corporation_id in corp_ids:
                    if webhook.webhook_url:
                        urls.append(webhook.webhook_url)
            return urls

    @classmethod
    def get_blueprint_sharing_webhooks(
        cls, corporation_id: int | None
    ) -> list["NotificationWebhook"]:
        if not corporation_id:
            return []
        # Django
        from django.db import NotSupportedError

        try:
            return list(
                cls.objects.filter(
                    webhook_type=cls.TYPE_BLUEPRINT_SHARING,
                    corporation_ids__contains=[corporation_id],
                    is_active=True,
                ).only("webhook_url", "ping_here")
            )
        except NotSupportedError:
            webhooks: list[NotificationWebhook] = []
            for webhook in cls.objects.filter(
                webhook_type=cls.TYPE_BLUEPRINT_SHARING,
                is_active=True,
            ).only("webhook_url", "ping_here", "corporation_ids"):
                corp_ids = list(getattr(webhook, "corporation_ids", []) or [])
                if corporation_id in corp_ids:
                    if webhook.webhook_url:
                        webhooks.append(webhook)
            return webhooks


class NotificationWebhookMessage(models.Model):
    """Track Discord webhook message IDs for cleanup."""

    webhook_type = models.CharField(
        max_length=32,
        choices=NotificationWebhook.TYPE_CHOICES,
    )
    webhook_url = models.URLField(max_length=500)
    message_id = models.CharField(max_length=32)
    buy_order = models.ForeignKey(
        "MaterialExchangeBuyOrder",
        on_delete=models.CASCADE,
        related_name="webhook_messages",
        null=True,
        blank=True,
    )
    copy_request = models.ForeignKey(
        "BlueprintCopyRequest",
        on_delete=models.CASCADE,
        related_name="webhook_messages",
        null=True,
        blank=True,
    )
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        default_permissions = ()
        indexes = [
            models.Index(fields=["webhook_type"], name="indy_webhook_msg_type"),
            models.Index(fields=["message_id"], name="indy_webhook_msg_id"),
            models.Index(fields=["buy_order"], name="indy_webhook_msg_buy"),
            models.Index(fields=["copy_request"], name="indy_webhook_msg_copy"),
        ]

    def __str__(self):
        return f"Webhook message {self.message_id}"


class WeeklyMiningPollConfig(models.Model):
    """Admin-only configuration for recurring Discord mining upgrade polls."""

    system_name = models.CharField(max_length=80)
    poll_name = models.CharField(max_length=180)
    channel_id = models.BigIntegerField(
        help_text="Discord channel ID used for posting."
    )
    ping_role_id = models.BigIntegerField(
        null=True,
        blank=True,
        help_text="Optional Discord role ID to ping when the poll is posted.",
    )
    options_json = models.JSONField(default=list, blank=True)
    current_winner_option = models.CharField(max_length=55, blank=True)
    crontab_schedule_id = models.PositiveIntegerField(
        null=True,
        blank=True,
        help_text="ID of the django-celery-beat crontab schedule to reuse.",
    )
    is_active = models.BooleanField(default=True)
    last_scheduled_post_at = models.DateTimeField(
        null=True,
        blank=True,
        help_text="Last time this config dispatched a weekly poll run.",
    )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = "Weekly Mining Poll Config"
        verbose_name_plural = "Weekly Mining Poll Configs"
        default_permissions = ()
        indexes = [
            models.Index(fields=["is_active"], name="indy_hub_wmp_active_idx"),
            models.Index(
                fields=["last_scheduled_post_at"],
                name="indy_hub_wmp_last_post_idx",
            ),
        ]

    def __str__(self) -> str:
        return f"{self.system_name} - {self.poll_name}"

    @property
    def options(self) -> list[str]:
        normalized: list[str] = []
        seen: set[str] = set()
        for raw_option in self.options_json or []:
            option = str(raw_option or "").strip()
            if not option:
                continue
            key = option.casefold()
            if key in seen:
                continue
            seen.add(key)
            normalized.append(option)
        return normalized

    def build_crontab(self):
        if not self.crontab_schedule_id:
            raise ValidationError(
                {"crontab_schedule_id": "A periodic-task crontab schedule is required."}
            )

        try:
            # Third Party
            from django_celery_beat.models import CrontabSchedule
        except ImportError as exc:
            raise ValidationError(
                {"crontab_schedule_id": "django_celery_beat is not installed."}
            ) from exc

        try:
            return CrontabSchedule.objects.get(pk=self.crontab_schedule_id).schedule
        except CrontabSchedule.DoesNotExist as exc:
            raise ValidationError(
                {"crontab_schedule_id": "Selected crontab schedule no longer exists."}
            ) from exc

    def build_question_text(
        self, *, tiebreak_round: int = 0, include_suffix: bool = True
    ) -> str:
        base_question = f"{self.system_name}: {self.poll_name}"
        if tiebreak_round > 0 and include_suffix:
            return f"{base_question} (Tiebreaker {tiebreak_round})"
        return base_question

    def clean(self):
        super().clean()

        if self.channel_id is None or int(self.channel_id) <= 0:
            raise ValidationError({"channel_id": "A Discord channel ID is required."})

        normalized_options = self.options
        if len(normalized_options) < 2:
            raise ValidationError(
                {"options_json": "At least two poll options are required."}
            )
        if len(normalized_options) > 10:
            raise ValidationError(
                {"options_json": "Discord native polls support at most 10 options."}
            )
        for option in normalized_options:
            if len(option) > 55:
                raise ValidationError(
                    {
                        "options_json": (
                            "Each poll option must be 55 characters or fewer "
                            "for Discord native polls."
                        )
                    }
                )

        if (
            self.current_winner_option
            and self.current_winner_option not in normalized_options
        ):
            raise ValidationError(
                {
                    "current_winner_option": (
                        "Current winner must match one of the configured poll options."
                    )
                }
            )

        try:
            self.build_crontab()
        except Exception as exc:
            if isinstance(exc, ValidationError):
                raise
            raise ValidationError(
                {
                    "crontab_schedule_id": f"Invalid crontab schedule: {exc}",
                }
            ) from exc

        if len(self.build_question_text()) > 300:
            raise ValidationError(
                {
                    "poll_name": (
                        "System name and poll name must fit within Discord's "
                        "300 character poll question limit."
                    )
                }
            )
        if len(self.build_question_text(tiebreak_round=3)) > 300:
            raise ValidationError(
                {
                    "poll_name": (
                        "System name and poll name are too long to include "
                        "the tie-breaker suffix."
                    )
                }
            )

    def save(self, *args, **kwargs):
        self.options_json = self.options
        super().save(*args, **kwargs)


class WeeklyMiningPollRun(models.Model):
    """A posted Discord poll run, including tie-break rounds and outcomes."""

    class Kind(models.TextChoices):
        MAIN = "main", "Main"
        TIEBREAKER = "tiebreaker", "Tiebreaker"

    class Status(models.TextChoices):
        PENDING_POST = "pending_post", "Pending post"
        OPEN = "open", "Open"
        PENDING_RESOLUTION = "pending_resolution", "Pending resolution"
        COMPLETED = "completed", "Completed"
        FAILED = "failed", "Failed"

    class ResolutionMethod(models.TextChoices):
        VOTE_WINNER = "vote_winner", "Vote winner"
        TIEBREAKER = "tiebreaker", "Spawned tie-breaker"
        NO_VOTES_PREVIOUS = "no_votes_previous", "No votes - previous winner"
        NO_VOTES_RANDOM = "no_votes_random", "No votes - random winner"
        FALLBACK_PREVIOUS = "fallback_previous", "Tie fallback - previous winner"
        FALLBACK_RANDOM = "fallback_random", "Tie fallback - random winner"

    config = models.ForeignKey(
        WeeklyMiningPollConfig,
        on_delete=models.CASCADE,
        related_name="runs",
    )
    parent_run = models.ForeignKey(
        "self",
        on_delete=models.CASCADE,
        related_name="child_runs",
        null=True,
        blank=True,
    )
    root_run = models.ForeignKey(
        "self",
        on_delete=models.CASCADE,
        related_name="descendant_runs",
        null=True,
        blank=True,
    )
    kind = models.CharField(max_length=16, choices=Kind.choices, default=Kind.MAIN)
    status = models.CharField(
        max_length=32,
        choices=Status.choices,
        default=Status.PENDING_POST,
    )
    tiebreak_round = models.PositiveSmallIntegerField(default=0)
    duration_hours = models.PositiveSmallIntegerField(default=24)
    discord_channel_id = models.BigIntegerField()
    discord_message_id = models.BigIntegerField(null=True, blank=True)
    ping_role_id = models.BigIntegerField(null=True, blank=True)
    question_text = models.CharField(max_length=300)
    option_labels = models.JSONField(default=list, blank=True)
    display_option_labels = models.JSONField(default=list, blank=True)
    previous_winner_option = models.CharField(max_length=55, blank=True)
    winning_option = models.CharField(max_length=55, blank=True)
    resolution_method = models.CharField(max_length=32, blank=True)
    total_votes = models.PositiveIntegerField(null=True, blank=True)
    resolution_attempts = models.PositiveSmallIntegerField(default=0)
    posted_at = models.DateTimeField(null=True, blank=True)
    closes_at = models.DateTimeField(null=True, blank=True)
    resolve_after = models.DateTimeField(null=True, blank=True)
    finalized_at = models.DateTimeField(null=True, blank=True)
    failure_reason = models.TextField(blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = "Weekly Mining Poll Run"
        verbose_name_plural = "Weekly Mining Poll Runs"
        default_permissions = ()
        ordering = ["-created_at"]
        indexes = [
            models.Index(
                fields=["status", "resolve_after"], name="indy_hub_wmpr_resolve_idx"
            ),
            models.Index(
                fields=["config", "created_at"], name="indy_hub_wmpr_cfg_created_idx"
            ),
            models.Index(fields=["root_run"], name="indy_hub_wmpr_root_idx"),
        ]

    def __str__(self) -> str:
        return f"{self.config.system_name} {self.get_kind_display()} #{self.id}"

    @property
    def effective_root_run_id(self) -> int:
        return self.root_run_id or self.id

    @property
    def is_open(self) -> bool:
        return self.status in {
            self.Status.PENDING_POST,
            self.Status.OPEN,
            self.Status.PENDING_RESOLUTION,
        }


class ProductionConfig(models.Model):
    PRODUCTION_CHOICES = [
        ("prod", "Produce"),
        ("buy", "Buy"),
        ("useless", "Useless"),
    ]

    user = models.ForeignKey(User, on_delete=models.CASCADE)
    simulation = models.ForeignKey(
        "ProductionSimulation",
        on_delete=models.CASCADE,
        related_name="production_configs",
        null=True,
        blank=True,
    )
    blueprint_type_id = models.BigIntegerField()  # Type ID of the main blueprint
    item_type_id = models.BigIntegerField()  # Type ID of the item within the tree
    production_mode = models.CharField(
        max_length=10,
        choices=PRODUCTION_CHOICES,
        default="prod",
    )
    quantity_needed = models.BigIntegerField(default=0)
    runs = models.IntegerField(default=1)  # Number of runs for the main blueprint
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        unique_together = ("simulation", "item_type_id")
        default_permissions = ()
        indexes = [
            models.Index(fields=["user", "blueprint_type_id", "runs"]),
            models.Index(fields=["user", "item_type_id"]),
            models.Index(fields=["simulation", "item_type_id"]),
        ]

    def __str__(self):
        return (
            f"{self.user.username} - BP:{self.blueprint_type_id} - "
            f"Item:{self.item_type_id} - {self.production_mode}"
        )


class BlueprintEfficiency(models.Model):
    """
    Store the user-defined ME/TE values for each blueprint.
    """

    user = models.ForeignKey(User, on_delete=models.CASCADE)
    blueprint_type_id = models.BigIntegerField()
    simulation = models.ForeignKey(
        "ProductionSimulation",
        on_delete=models.CASCADE,
        related_name="blueprint_efficiencies",
    )
    material_efficiency = models.IntegerField(
        default=0, validators=[MinValueValidator(0), MaxValueValidator(10)]
    )
    time_efficiency = models.IntegerField(
        default=0, validators=[MinValueValidator(0), MaxValueValidator(20)]
    )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        unique_together = ("simulation", "blueprint_type_id")
        default_permissions = ()
        indexes = [
            models.Index(fields=["user", "blueprint_type_id"]),
            models.Index(fields=["simulation", "blueprint_type_id"]),
        ]

    def __str__(self):
        return (
            f"{self.user.username} - BP:{self.blueprint_type_id} - "
            f"ME:{self.material_efficiency} TE:{self.time_efficiency}"
        )


class CustomPrice(models.Model):
    """
    Store the user-defined manual prices for each item in the Financial tab.
    """

    user = models.ForeignKey(User, on_delete=models.CASCADE)
    item_type_id = models.BigIntegerField()
    simulation = models.ForeignKey(
        "ProductionSimulation", on_delete=models.CASCADE, related_name="custom_prices"
    )
    unit_price = models.DecimalField(max_digits=20, decimal_places=2, default=0)
    is_sale_price = models.BooleanField(
        default=False
    )  # True when this is the sale price of the final product
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        unique_together = ("simulation", "item_type_id", "is_sale_price")
        default_permissions = ()
        indexes = [
            models.Index(fields=["user", "item_type_id"]),
            models.Index(fields=["simulation", "item_type_id"]),
        ]

    def __str__(self):
        price_type = "Sale" if self.is_sale_price else "Cost"
        return f"{self.user.username} - Item:{self.item_type_id} - {price_type}: {self.unit_price}"


class ProductionSimulation(models.Model):
    """
    Metadata for saved production simulations per user.
    Each simulation stores every configuration: toggles, ME/TE, manual prices, and more.
    """

    user = models.ForeignKey(User, on_delete=models.CASCADE)
    blueprint_type_id = models.BigIntegerField(null=True, blank=True)
    blueprint_name = models.CharField(max_length=255, blank=True, default="")
    runs = models.IntegerField(default=1)
    simulation_name = models.CharField(max_length=255, blank=True)
    # NULL (not "") for unnamed simulations: every backend treats NULLs as
    # distinct in a unique index, so one user may keep many unnamed snapshots
    # while named ones stay unique. A conditional/partial constraint would be
    # silently dropped on MySQL/MariaDB.
    simulation_name_normalized = models.CharField(
        max_length=255, blank=True, null=True, default=None
    )

    # Summary metadata
    total_items = models.IntegerField(default=0)
    total_buy_items = models.IntegerField(default=0)
    total_prod_items = models.IntegerField(default=0)
    estimated_cost = models.DecimalField(max_digits=20, decimal_places=2, default=0)
    estimated_revenue = models.DecimalField(max_digits=20, decimal_places=2, default=0)
    estimated_profit = models.DecimalField(max_digits=20, decimal_places=2, default=0)

    # Overall simulation configuration
    active_tab = models.CharField(max_length=50, default="materials")
    ui_state = models.JSONField(default=dict, blank=True)

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        default_permissions = ()
        ordering = ["-updated_at"]
        indexes = [
            models.Index(fields=["user", "-updated_at"]),
            models.Index(fields=["user", "blueprint_type_id"]),
        ]
        constraints = [
            models.UniqueConstraint(
                fields=["user", "simulation_name_normalized"],
                name="indy_sim_user_name_normalized_uniq",
            ),
        ]

    def __str__(self):
        name = self.simulation_name or self.display_name
        return f"{self.user.username} - {name}"

    @staticmethod
    def normalize_simulation_name(value: str) -> str | None:
        """Collapse whitespace and case so per-user names compare consistently.

        Returns None for an empty name so unnamed snapshots stay unconstrained.
        """
        normalized = " ".join((value or "").split()).casefold()
        return normalized or None

    def save(self, *args, **kwargs):
        self.simulation_name_normalized = self.normalize_simulation_name(
            self.simulation_name
        )
        # A partial save that touches the name must also persist its normalized
        # key, otherwise uniqueness would keep guarding the previous value.
        update_fields = kwargs.get("update_fields")
        if update_fields is not None:
            update_fields = set(update_fields)
            if "simulation_name" in update_fields:
                update_fields.add("simulation_name_normalized")
            kwargs["update_fields"] = update_fields
        super().save(*args, **kwargs)

    @property
    def display_name(self):
        products = list(self.products.all())
        product_count = len(products)
        if product_count > 1:
            total_runs = sum(p.runs for p in products)
            summary = f"{product_count} products, {total_runs} runs"
            if self.simulation_name:
                return f"{self.simulation_name} ({summary})"
            return f"Multi-product Batch ({summary})"
        elif product_count == 1:
            prod = products[0]
            bp_name = prod.blueprint_name or self.blueprint_name or "Blueprint"
            r = prod.runs
            if self.simulation_name:
                return f"{self.simulation_name} ({bp_name} x{r})"
            return f"{bp_name} x{r}"

        # Fallback if no ProductionSimulationProduct rows exist (e.g. legacy in-memory)
        bp_label = self.blueprint_name or (
            f"Blueprint {self.blueprint_type_id}"
            if self.blueprint_type_id
            else "Simulation"
        )
        if self.simulation_name:
            return f"{self.simulation_name} ({bp_label} x{self.runs})"
        return f"{bp_label} x{self.runs}"

    def get_products(self):
        """Return every product associated with this simulation in display order."""
        prods = list(self.products.all())
        if not prods and self.blueprint_type_id:
            return [
                ProductionSimulationProduct(
                    simulation=self,
                    blueprint_type_id=self.blueprint_type_id,
                    blueprint_name=self.blueprint_name
                    or get_type_name(self.blueprint_type_id)
                    or "Blueprint",
                    runs=self.runs or 1,
                    sort_order=0,
                )
            ]
        return prods

    @property
    def total_runs_count(self) -> int:
        """Return total runs across all products, falling back to simulation.runs."""
        products = list(self.products.all())
        if products:
            return sum(p.runs for p in products)
        return self.runs or 0

    def get_production_configs(self):
        """Return every Prod/Buy/Useless configuration for this simulation."""
        return self.production_configs.all()

    @property
    def productionconfig_set(self):
        """Legacy compatibility for the old Django relation name."""
        return self.production_configs

    def get_blueprint_efficiencies(self):
        """Return every ME/TE configuration for this simulation."""
        return self.blueprint_efficiencies.all()

    def get_custom_prices(self):
        """Return every manual price for this simulation."""
        return self.custom_prices.all()

    @property
    def product_type_id(self) -> int | None:
        """Return the likely manufactured item type id for icon display."""
        bp_id = self.blueprint_type_id
        if not bp_id:
            first_product = self.products.first()
            if first_product:
                bp_id = first_product.blueprint_type_id
        if bp_id:
            product_id = get_blueprint_product_type_id(bp_id)
            if product_id:
                return product_id
            try:
                return int(bp_id)
            except (TypeError, ValueError):
                return None
        return None

    @property
    def product_icon_url(self) -> str | None:
        """Return the product render URL if available (matching blueprint listing)."""
        type_id = self.product_type_id
        if not type_id:
            return None
        return f"https://images.evetech.net/types/{type_id}/render?size=32"

    @property
    def blueprint_icon_url(self) -> str | None:
        """Return the blueprint icon URL for fallback display."""
        bp_id = self.blueprint_type_id
        if not bp_id:
            first_product = self.products.first()
            if first_product:
                bp_id = first_product.blueprint_type_id
        if not bp_id:
            return None
        return f"https://images.evetech.net/types/{int(bp_id)}/bp?size=32"

    @property
    def profit_margin(self):
        """Calculate the profit margin percentage."""
        if self.estimated_revenue > 0:
            return float((self.estimated_profit / self.estimated_revenue) * 100)
        return 0.0


class ProductionSimulationProduct(models.Model):
    """
    An individual product blueprint with independent runs inside a multi-product simulation.
    """

    simulation = models.ForeignKey(
        ProductionSimulation,
        on_delete=models.CASCADE,
        related_name="products",
    )
    blueprint_type_id = models.BigIntegerField()
    blueprint_name = models.CharField(max_length=255)
    runs = models.IntegerField(default=1)
    sort_order = models.PositiveIntegerField(default=0)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        default_permissions = ()
        ordering = ["sort_order", "id"]
        indexes = [
            models.Index(fields=["simulation", "sort_order"]),
            models.Index(fields=["blueprint_type_id"]),
        ]

    def __str__(self):
        return f"{self.blueprint_name} x{self.runs} (Sim #{self.simulation_id})"

    @property
    def product_type_id(self) -> int | None:
        """Return the likely manufactured item type id for icon display."""
        product_id = get_blueprint_product_type_id(self.blueprint_type_id)
        if product_id:
            return product_id
        if self.blueprint_type_id:
            try:
                return int(self.blueprint_type_id)
            except (TypeError, ValueError):
                return None
        return None

    @property
    def product_icon_url(self) -> str | None:
        """Return the product render URL if available."""
        type_id = self.product_type_id
        if not type_id:
            return None
        return f"https://images.evetech.net/types/{type_id}/render?size=32"

    @property
    def blueprint_icon_url(self) -> str | None:
        """Return the blueprint icon URL for fallback display."""
        if not self.blueprint_type_id:
            return None
        return (
            f"https://images.evetech.net/types/{int(self.blueprint_type_id)}/bp?size=32"
        )


class ProductionSimulationPreference(models.Model):
    """User defaults for the simulator; private selections never enter shares."""

    user = models.OneToOneField(
        User,
        on_delete=models.CASCADE,
        related_name="production_simulation_preferences",
    )
    state = models.JSONField(default=dict, blank=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        default_permissions = ()


# ============================================================================
# Buyback (Corp Supply Hub) Models
# ============================================================================


class MaterialExchangeSettings(models.Model):
    """Global settings for Buyback enable/disable state."""

    is_enabled = models.BooleanField(
        default=True,
        help_text=_("Enable/disable the Buyback module"),
    )
    stats_selected_corporation_id = models.BigIntegerField(
        null=True,
        blank=True,
        help_text=_("Saved corporation selection for Buyback stats."),
    )
    stats_selected_wallet_division = models.IntegerField(
        null=True,
        blank=True,
        validators=[MinValueValidator(1), MaxValueValidator(7)],
        help_text=_("Saved wallet division selection for Buyback stats."),
    )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Buyback Settings")
        verbose_name_plural = _("Buyback Settings")
        default_permissions = ()

    def __str__(self):
        return f"Buyback Settings (enabled={self.is_enabled})"

    @classmethod
    def get_solo(cls) -> "MaterialExchangeSettings":
        settings_obj = cls.objects.first()
        if settings_obj:
            return settings_obj
        return cls.objects.create()


class MaterialExchangeConfig(models.Model):
    """
    Global configuration for the Buyback hub.
    Stores structure location, hangar division, and pricing rules.
    """

    # ESI targeting
    corporation_id = models.BigIntegerField(
        help_text=_("Corporation ID owning the hub hangar")
    )
    structure_id = models.BigIntegerField(
        help_text=_("Structure or station ID where the hub is located")
    )
    structure_name = models.CharField(max_length=255, blank=True)
    sell_structure_ids = models.JSONField(
        blank=True,
        default=list,
        help_text=_(
            "List of structure IDs where members can SELL to the hub. Empty = use primary structure."
        ),
    )
    sell_structure_names = models.JSONField(
        blank=True,
        default=list,
        help_text=_(
            "Cached structure names aligned with sell_structure_ids (same order)."
        ),
    )
    buy_structure_ids = models.JSONField(
        blank=True,
        default=list,
        help_text=_(
            "List of structure IDs where members can BUY from the hub. Empty = use primary structure when enabled."
        ),
    )
    buy_structure_names = models.JSONField(
        blank=True,
        default=list,
        help_text=_(
            "Cached structure names aligned with buy_structure_ids (same order)."
        ),
    )
    buy_enabled = models.BooleanField(
        default=True,
        help_text=_("Enable/disable Buyback buy orders."),
    )
    allow_fitted_ships = models.BooleanField(
        default=False,
        help_text=_(
            "When enabled, fitted ships and their fitted/cargo contents are allowed in sell listings."
        ),
    )
    LOCATION_MATCH_MODE_CHOICES = [
        ("name_or_id", _("Match by name or ID")),
        ("strict_id", _("Match by ID only")),
    ]
    location_match_mode = models.CharField(
        max_length=20,
        choices=LOCATION_MATCH_MODE_CHOICES,
        default="name_or_id",
        help_text=_("How contract locations are matched during validation."),
    )
    hangar_division = models.IntegerField(
        default=1,
        validators=[MinValueValidator(1), MaxValueValidator(7)],
        help_text=_("Corp hangar division (1-7)"),
    )

    # Pricing rules
    PRICE_BASE_CHOICES = [
        ("buy", _("Jita Buy Price")),
        ("sell", _("Jita Sell Price")),
    ]

    sell_markup_percent = models.DecimalField(
        max_digits=5,
        decimal_places=2,
        default=0,
        help_text=_("Markup % applied when members sell to hub"),
    )
    sell_markup_base = models.CharField(
        max_length=10,
        choices=PRICE_BASE_CHOICES,
        default="buy",
        help_text=_("Base price to apply sell markup on (Jita Buy or Jita Sell)"),
    )

    buy_markup_percent = models.DecimalField(
        max_digits=5,
        decimal_places=2,
        default=5,
        help_text=_("Markup % applied when members buy from hub"),
    )
    buy_markup_base = models.CharField(
        max_length=10,
        choices=PRICE_BASE_CHOICES,
        default="buy",
        help_text=_("Base price to apply buy markup on (Jita Buy or Jita Sell)"),
    )

    enforce_jita_price_bounds = models.BooleanField(
        default=False,
        help_text=_(
            "Optional safety clamp: Jita Sell + negative % will not go below Jita Buy, "
            "and Jita Buy + positive % will not go above Jita Sell."
        ),
    )

    use_refined_minerals_for_ore_pricing_sell = models.BooleanField(
        default=False,
        help_text=_(
            "When enabled, the SELL page prices ores by their refined mineral yield "
            "(what the hub pays members for each yielded mineral) times the configured refine rate."
        ),
    )
    use_refined_minerals_for_ore_pricing_buy = models.BooleanField(
        default=False,
        help_text=_(
            "When enabled, the BUY page prices ores by their refined mineral yield "
            "(what the hub charges members for each yielded mineral) times the configured refine rate."
        ),
    )
    ore_refine_rate_percent = models.DecimalField(
        max_digits=5,
        decimal_places=2,
        default=Decimal("0"),
        validators=[MinValueValidator(Decimal("0")), MaxValueValidator(Decimal("100"))],
        help_text=_(
            "Effective refine rate (0-100) used when refined-mineral ore pricing is enabled."
        ),
    )

    notify_admins_on_sell_anomaly = models.BooleanField(
        default=True,
        help_text=_(
            "When enabled, Material Hub admins are notified when a sell contract anomaly is detected."
        ),
    )

    # Capital order defaults and safeguards
    capital_default_price_dread = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_("Default internal guideline price for dread orders."),
    )
    capital_default_price_carrier = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_("Default internal guideline price for carrier orders."),
    )
    capital_default_price_fax = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_("Default internal guideline price for FAX orders."),
    )
    capital_default_eta_min_days_dread = models.PositiveSmallIntegerField(default=14)
    capital_default_eta_max_days_dread = models.PositiveSmallIntegerField(default=28)
    capital_default_eta_min_days_carrier = models.PositiveSmallIntegerField(default=14)
    capital_default_eta_max_days_carrier = models.PositiveSmallIntegerField(default=28)
    capital_default_eta_min_days_fax = models.PositiveSmallIntegerField(default=14)
    capital_default_eta_max_days_fax = models.PositiveSmallIntegerField(default=28)
    capital_default_lead_time_days = models.PositiveSmallIntegerField(
        default=0,
        help_text=_("Default lead-time days added to generated ETA guidance."),
    )
    capital_auto_cancel_on_state_change = models.BooleanField(
        default=False,
        help_text=_(
            "Automatically cancel eligible capital orders when requester leaves the configured preapproved state."
        ),
    )
    capital_auto_cancel_preapproved_state_names = models.JSONField(
        default=list,
        blank=True,
        help_text=_(
            "State names treated as preapproved for capital-order auto-cancel checks."
        ),
    )
    capital_auto_cancel_eligible_statuses = models.JSONField(
        default=list,
        blank=True,
        help_text=_(
            "Capital order statuses eligible for auto-cancel when requester leaves preapproved state."
        ),
    )
    CAPITAL_AUTO_CANCEL_DELAY_HOURS = "hours"
    CAPITAL_AUTO_CANCEL_DELAY_DAYS = "days"
    CAPITAL_AUTO_CANCEL_DELAY_UNIT_CHOICES = [
        (CAPITAL_AUTO_CANCEL_DELAY_HOURS, _("Hours")),
        (CAPITAL_AUTO_CANCEL_DELAY_DAYS, _("Days")),
    ]
    capital_auto_cancel_delay_value = models.PositiveIntegerField(
        default=0,
        help_text=_(
            "Grace period before auto-cancel once requester is in the wrong state. 0 means immediate."
        ),
    )
    capital_auto_cancel_delay_unit = models.CharField(
        max_length=8,
        choices=CAPITAL_AUTO_CANCEL_DELAY_UNIT_CHOICES,
        default=CAPITAL_AUTO_CANCEL_DELAY_HOURS,
    )
    capital_disabled_ship_type_ids = models.JSONField(
        default=list,
        blank=True,
        help_text=_(
            "Ship type IDs hidden from the capital order menu for this configuration."
        ),
    )
    capital_custom_ship_options = models.JSONField(
        default=list,
        blank=True,
        help_text=_(
            "Custom capital menu entries. Each row should define type_id, type_name, "
            "ship_class, optional ship_class_label, and optional enabled."
        ),
    )
    capital_disabled_ship_groups = models.JSONField(
        default=list,
        blank=True,
        help_text=_(
            "Ship-group keys hidden from the capital order menu (for example dread, carrier, fax)."
        ),
    )
    capital_ship_estimated_price_overrides = models.JSONField(
        default=list,
        blank=True,
        help_text=_(
            "Per-ship estimated price overrides. Each row should define type_id and price_isk."
        ),
    )
    capital_ship_auto_estimated_prices = models.JSONField(
        default=list,
        blank=True,
        help_text=_(
            "System-managed per-ship estimated prices from public contract data. "
            "Each row should define type_id, price_isk, and optional metadata."
        ),
    )
    capital_upfront_payment_required = models.BooleanField(
        default=False,
        help_text=_(
            "When enabled, capital orders require upfront payment before production begins."
        ),
    )
    capital_upfront_payment_reason = models.TextField(
        blank=True,
        default="",
        help_text=_(
            "Custom reason / policy details displayed to pilots explaining why upfront payment is required."
        ),
    )
    capital_upfront_payment_refunds_allowed = models.BooleanField(
        default=False,
        help_text=_(
            "Indicates whether refunds are allowed if the production structure is destroyed during build."
        ),
    )

    # Market group filters
    allowed_market_groups_buy = models.JSONField(
        blank=True,
        default=list,
        help_text=_(
            "List of market group IDs allowed for buying. Empty = all industry market groups allowed."
        ),
    )
    allowed_market_groups_buy_by_structure = models.JSONField(
        blank=True,
        default=dict,
        help_text=_(
            "Per-buy-location market group rules. Key = structure ID. "
            "Value = list of market group IDs allowed for that buy location."
        ),
    )
    allowed_market_groups_sell = models.JSONField(
        blank=True,
        default=list,
        help_text=_(
            "List of market group IDs allowed for selling. Empty = all industry market groups allowed."
        ),
    )
    allowed_market_groups_sell_by_structure = models.JSONField(
        blank=True,
        default=dict,
        help_text=_(
            "Per-sell-location market group rules. Key = structure ID. "
            "Value = list of market group IDs, or null to allow all groups."
        ),
    )
    sell_market_group_profiles = models.JSONField(
        blank=True,
        default=list,
        help_text=_(
            "Saved sell-side market-group profiles. Each row can define name, "
            "default flag, allow_all, and selected market group IDs."
        ),
    )
    buy_market_group_profiles = models.JSONField(
        blank=True,
        default=list,
        help_text=_(
            "Saved buy-side market-group profiles. Each row can define name, "
            "default flag, and selected market group IDs."
        ),
    )
    profile_item_price_overrides = models.JSONField(
        blank=True,
        default=list,
        help_text=_(
            "Per-item pricing overrides scoped to a saved sell or buy market-group profile. "
            "Each row can define the target type, the side-specific profile name, and fixed "
            "price and/or markup overrides for the matching side."
        ),
    )
    market_group_price_overrides = models.JSONField(
        blank=True,
        default=list,
        help_text=_(
            "Per-market-group pricing overrides. Each row can define fixed price and/or markup overrides "
            "for sell and buy sides."
        ),
    )
    container_price_overrides = models.JSONField(
        blank=True,
        default=dict,
        help_text=_(
            "Pricing overrides for items inside containers/cans. Supports fixed price and/or markup "
            "overrides for sell and buy sides."
        ),
    )

    # Stock sync
    last_stock_sync = models.DateTimeField(blank=True, null=True)
    last_price_sync = models.DateTimeField(blank=True, null=True)

    # Status
    is_active = models.BooleanField(
        default=True, help_text=_("Enable/disable the Buyback")
    )

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Buyback Configuration")
        verbose_name_plural = _("Buyback Configurations")
        default_permissions = ()

    def __str__(self):
        return f"Buyback Config (Corp {self.corporation_id})"

    def _normalize_structure_ids(self, raw_ids) -> list[int]:
        ids: list[int] = []
        for raw in raw_ids or []:
            try:
                value = int(raw)
            except (TypeError, ValueError):
                continue
            if value <= 0:
                continue
            if value not in ids:
                ids.append(value)
        return ids

    def _build_name_map(self, ids: list[int], names: list[str]) -> dict[int, str]:
        mapping: dict[int, str] = {}
        for idx, sid in enumerate(ids):
            try:
                name = names[idx]
            except Exception:
                name = ""
            if name:
                mapping[int(sid)] = str(name)
        return mapping

    def get_sell_structure_ids(self, *, include_primary: bool = True) -> list[int]:
        ids = self._normalize_structure_ids(self.sell_structure_ids)
        if ids or not include_primary:
            return ids
        try:
            primary = int(self.structure_id)
        except (TypeError, ValueError):
            primary = 0
        return [primary] if primary > 0 else []

    def get_buy_structure_ids(self, *, include_primary: bool = True) -> list[int]:
        ids = self._normalize_structure_ids(self.buy_structure_ids)
        if ids or not include_primary:
            return ids
        try:
            primary = int(self.structure_id)
        except (TypeError, ValueError):
            primary = 0
        return [primary] if primary > 0 else []

    def get_sell_structure_name_map(self) -> dict[int, str]:
        ids = self.get_sell_structure_ids(include_primary=False)
        mapping = self._build_name_map(ids, list(self.sell_structure_names or []))
        if not mapping and self.structure_id and self.structure_name:
            try:
                mapping[int(self.structure_id)] = str(self.structure_name)
            except (TypeError, ValueError):
                pass
        return mapping

    def get_buy_structure_name_map(self) -> dict[int, str]:
        ids = self.get_buy_structure_ids(include_primary=False)
        mapping = self._build_name_map(ids, list(self.buy_structure_names or []))
        if not mapping and self.structure_id and self.structure_name:
            try:
                mapping[int(self.structure_id)] = str(self.structure_name)
            except (TypeError, ValueError):
                pass
        return mapping

    def get_sell_market_group_map(self) -> dict[int, list[int] | None]:
        """Return per-sell-location market group rules keyed by structure ID.

        Mapping values:
        - `None`: all groups allowed for that structure.
        - `list[int]`: explicitly allowed grouped market IDs for that structure.
        """

        raw_mapping = getattr(self, "allowed_market_groups_sell_by_structure", None)
        if not isinstance(raw_mapping, dict):
            return {}

        normalized: dict[int, list[int] | None] = {}
        for raw_sid, raw_groups in raw_mapping.items():
            try:
                sid = int(raw_sid)
            except (TypeError, ValueError):
                continue
            if sid <= 0:
                continue

            if raw_groups is None:
                normalized[sid] = None
                continue

            if not isinstance(raw_groups, (list, tuple, set)):
                continue

            groups: list[int] = []
            for raw_gid in raw_groups:
                try:
                    gid = int(raw_gid)
                except (TypeError, ValueError):
                    continue
                if gid <= 0:
                    continue
                if gid not in groups:
                    groups.append(gid)
            normalized[sid] = groups

        return normalized

    def get_buy_market_group_map(self) -> dict[int, list[int] | None]:
        """Return per-buy-location market group rules keyed by structure ID."""

        raw_mapping = getattr(self, "allowed_market_groups_buy_by_structure", None)
        normalized: dict[int, list[int] | None] = {}
        mapping_found = False
        if isinstance(raw_mapping, dict):
            for raw_sid, raw_groups in raw_mapping.items():
                try:
                    sid = int(raw_sid)
                except (TypeError, ValueError):
                    continue
                if sid <= 0:
                    continue
                if raw_groups is None:
                    normalized[sid] = None
                    mapping_found = True
                    continue
                if not isinstance(raw_groups, (list, tuple, set)):
                    continue
                groups: list[int] = []
                for raw_gid in raw_groups:
                    try:
                        gid = int(raw_gid)
                    except (TypeError, ValueError):
                        continue
                    if gid <= 0:
                        continue
                    if gid not in groups:
                        groups.append(gid)
                normalized[sid] = groups
                mapping_found = True

        if mapping_found:
            return normalized

        fallback_groups = self._normalize_structure_ids(
            getattr(self, "allowed_market_groups_buy", None) or []
        )
        if not fallback_groups:
            return {}

        fallback_mapping: dict[int, list[int]] = {}
        for sid in self.get_buy_structure_ids(include_primary=False):
            fallback_mapping[int(sid)] = list(fallback_groups)
        return fallback_mapping

    def get_capital_preapproved_state_names(self) -> list[str]:
        raw = list(
            getattr(self, "capital_auto_cancel_preapproved_state_names", []) or []
        )
        normalized: list[str] = []
        for value in raw:
            name = str(value or "").strip()
            if not name:
                continue
            if name not in normalized:
                normalized.append(name)
        if normalized:
            return normalized
        return ["Pre-Approved", "Preapproved"]

    def get_capital_auto_cancel_preapproved_state_names(self) -> list[str]:
        """Backwards-compatible alias for legacy call sites."""
        return self.get_capital_preapproved_state_names()

    def get_capital_auto_cancel_eligible_statuses(self) -> list[str]:
        raw = list(getattr(self, "capital_auto_cancel_eligible_statuses", []) or [])
        normalized: list[str] = []
        for value in raw:
            status = str(value or "").strip().lower()
            if not status:
                continue
            if status not in normalized:
                normalized.append(status)
        if normalized:
            return normalized
        return [
            "waiting",
            "gathering_materials",
            "in_production",
            "contract_created",
            "anomaly",
        ]

    def get_capital_auto_cancel_grace_delta(self) -> timedelta:
        try:
            value = int(getattr(self, "capital_auto_cancel_delay_value", 0) or 0)
        except (TypeError, ValueError):
            value = 0
        value = max(0, value)
        unit = (
            str(getattr(self, "capital_auto_cancel_delay_unit", "") or "")
            .strip()
            .lower()
        )
        if unit == self.CAPITAL_AUTO_CANCEL_DELAY_DAYS:
            return timedelta(days=value)
        return timedelta(hours=value)

    def get_capital_disabled_ship_type_ids(self) -> list[int]:
        raw_ids = list(getattr(self, "capital_disabled_ship_type_ids", []) or [])
        normalized: list[int] = []
        for raw_id in raw_ids:
            try:
                type_id = int(raw_id)
            except (TypeError, ValueError):
                continue
            if type_id <= 0:
                continue
            if type_id not in normalized:
                normalized.append(type_id)
        return normalized

    def get_capital_disabled_ship_groups(self) -> list[str]:
        raw_groups = list(getattr(self, "capital_disabled_ship_groups", []) or [])
        normalized: list[str] = []
        for raw_group in raw_groups:
            group_value = str(raw_group or "").strip().lower()
            if not group_value:
                continue
            group_value = group_value.replace("-", "_").replace(" ", "_")
            group_value = "".join(
                char if (char.isalnum() or char == "_") else "_" for char in group_value
            ).strip("_")
            if not group_value:
                continue
            if group_value not in normalized:
                normalized.append(group_value)
        return normalized

    def get_capital_custom_ship_options(self) -> list[dict[str, object]]:
        raw_entries = list(getattr(self, "capital_custom_ship_options", []) or [])
        normalized_by_type: dict[int, dict[str, object]] = {}
        for entry in raw_entries:
            if not isinstance(entry, dict):
                continue
            try:
                type_id = int(entry.get("type_id") or 0)
            except (TypeError, ValueError):
                continue
            if type_id <= 0:
                continue

            type_name = str(entry.get("type_name") or "").strip()
            if not type_name:
                continue

            ship_class = str(entry.get("ship_class") or "").strip().lower()
            if not ship_class:
                continue
            ship_class = "".join(
                char if (char.isalnum() or char == "_") else "_"
                for char in ship_class.replace("-", "_").replace(" ", "_")
            ).strip("_")
            if not ship_class:
                continue

            ship_class_label = str(entry.get("ship_class_label") or "").strip()
            if not ship_class_label:
                ship_class_label = ship_class.replace("_", " ").title()

            enabled_raw = entry.get("enabled", True)
            if isinstance(enabled_raw, str):
                enabled = str(enabled_raw).strip().lower() not in {
                    "0",
                    "false",
                    "no",
                    "off",
                }
            else:
                enabled = bool(enabled_raw)
            normalized_by_type[type_id] = {
                "type_id": type_id,
                "type_name": type_name,
                "ship_class": ship_class,
                "ship_class_label": ship_class_label,
                "enabled": enabled,
            }

        return list(normalized_by_type.values())

    def get_capital_ship_estimated_price_map(self) -> dict[int, Decimal]:
        raw_rows = list(
            getattr(self, "capital_ship_estimated_price_overrides", []) or []
        )
        normalized: dict[int, Decimal] = {}
        for row in raw_rows:
            if not isinstance(row, dict):
                continue
            try:
                type_id = int(row.get("type_id") or 0)
            except (TypeError, ValueError):
                continue
            if type_id <= 0:
                continue
            try:
                price_value = Decimal(str(row.get("price_isk") or "0")).quantize(
                    Decimal("0.01")
                )
            except Exception:
                continue
            if price_value <= 0:
                continue
            normalized[type_id] = price_value
        return normalized

    def get_capital_ship_auto_estimate_rows(self) -> list[dict[str, object]]:
        raw_rows = list(getattr(self, "capital_ship_auto_estimated_prices", []) or [])
        normalized_by_type: dict[int, dict[str, object]] = {}
        for row in raw_rows:
            if not isinstance(row, dict):
                continue
            try:
                type_id = int(row.get("type_id") or 0)
            except (TypeError, ValueError):
                continue
            if type_id <= 0:
                continue
            try:
                price_value = Decimal(str(row.get("price_isk") or "0")).quantize(
                    Decimal("0.01")
                )
            except Exception:
                continue
            if price_value <= 0:
                continue

            normalized: dict[str, object] = {
                "type_id": type_id,
                "price_isk": price_value,
            }
            try:
                contract_count = int(row.get("contract_count") or 0)
            except (TypeError, ValueError):
                contract_count = 0
            if contract_count > 0:
                normalized["contract_count"] = contract_count

            updated_at = str(row.get("updated_at") or "").strip()
            if updated_at:
                normalized["updated_at"] = updated_at

            normalized_by_type[type_id] = normalized

        return list(normalized_by_type.values())

    def get_capital_ship_auto_estimate_row_map(self) -> dict[int, dict[str, object]]:
        return {
            int(row["type_id"]): row
            for row in self.get_capital_ship_auto_estimate_rows()
            if int(row.get("type_id") or 0) > 0
        }

    def get_capital_ship_auto_estimated_price_map(self) -> dict[int, Decimal]:
        return {
            int(type_id): Decimal(str(row.get("price_isk")))
            for type_id, row in self.get_capital_ship_auto_estimate_row_map().items()
            if row.get("price_isk") is not None
        }

    def get_capital_ship_effective_estimated_price_map(self) -> dict[int, Decimal]:
        auto_map = self.get_capital_ship_auto_estimated_price_map()
        manual_map = self.get_capital_ship_estimated_price_map()
        return {**auto_map, **manual_map}


class MaterialExchangeItemPriceOverride(models.Model):
    """Per-item Buyback price override for a configuration."""

    config = models.ForeignKey(
        MaterialExchangeConfig,
        on_delete=models.CASCADE,
        related_name="item_price_overrides",
    )
    type_id = models.IntegerField(help_text=_("EVE item type ID"))
    type_name = models.CharField(max_length=255, blank=True, db_index=True)
    # Used when a member sells TO hub (sell page): hub pays this price per unit.
    sell_price_override = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_("Override payout price per unit when members sell to hub."),
    )
    # Used when a member buys FROM hub (buy page): member pays this price per unit.
    buy_price_override = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_("Override purchase price per unit when members buy from hub."),
    )
    sell_markup_percent_override = models.DecimalField(
        max_digits=6,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_(
            "Override sell markup % applied when members sell to hub (same format as global sell markup)."
        ),
    )
    sell_markup_base_override = models.CharField(
        max_length=8,
        choices=[("buy", _("Jita Buy")), ("sell", _("Jita Sell"))],
        null=True,
        blank=True,
        help_text=_(
            "Override base price for sell side markup (Jita Buy or Jita Sell)."
        ),
    )
    buy_markup_percent_override = models.DecimalField(
        max_digits=6,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_(
            "Override buy markup % applied when members buy from hub (same format as global buy markup)."
        ),
    )
    buy_markup_base_override = models.CharField(
        max_length=8,
        choices=[("buy", _("Jita Buy")), ("sell", _("Jita Sell"))],
        null=True,
        blank=True,
        help_text=_("Override base price for buy side markup (Jita Buy or Jita Sell)."),
    )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Buyback Item Price Override")
        verbose_name_plural = _("Buyback Item Price Overrides")
        default_permissions = ()
        unique_together = ("config", "type_id")
        indexes = [
            models.Index(fields=["config", "type_id"], name="me_ovr_cfg_type_idx"),
            models.Index(fields=["type_name"], name="me_ovr_typename_idx"),
        ]

    def __str__(self):
        return f"{self.type_name or self.type_id} override @ config {self.config_id}"


class CachedCorporationAsset(models.Model):
    """Cached corporation assets fetched from ESI for reuse across views/tasks."""

    corporation_id = models.BigIntegerField(db_index=True)
    item_id = models.BigIntegerField(blank=True, null=True, db_index=True)
    location_id = models.BigIntegerField(db_index=True)
    location_flag = models.CharField(max_length=50, blank=True, db_index=True)
    type_id = models.BigIntegerField(db_index=True)
    set_name = models.CharField(max_length=255, blank=True)
    quantity = models.BigIntegerField(default=0)
    is_singleton = models.BooleanField(default=False)
    is_blueprint = models.BooleanField(default=False)
    synced_at = models.DateTimeField(default=timezone.now, db_index=True)

    class Meta:
        verbose_name = "Cached Corporation Asset"
        verbose_name_plural = "Cached Corporation Assets"
        default_permissions = ()
        db_table = "indy_hub_corp_assets"
        indexes = [
            models.Index(
                fields=["corporation_id", "location_id"], name="cca_corp_loc_idx"
            ),
            models.Index(
                fields=["corporation_id", "type_id"], name="cca_corp_type_idx"
            ),
            models.Index(
                fields=["corporation_id", "location_flag"], name="cca_corp_flag_idx"
            ),
        ]

    def __str__(self):
        return f"Corp {self.corporation_id} asset {self.type_id} @ {self.location_id} ({self.location_flag})"


class CachedCorporationDivision(models.Model):
    """Cached corporation hangar division names from ESI."""

    corporation_id = models.BigIntegerField(db_index=True)
    division = models.IntegerField()
    name = models.CharField(max_length=255)
    synced_at = models.DateTimeField(default=timezone.now, db_index=True)

    class Meta:
        unique_together = ("corporation_id", "division")
        default_permissions = ()
        indexes = [
            models.Index(
                fields=["corporation_id", "division"], name="ccd_corp_div_idx"
            ),
        ]

    def __str__(self):
        return f"Corp {self.corporation_id} division {self.division}: {self.name}"


class CachedCharacterAsset(models.Model):
    """Cached character assets fetched from ESI for reuse across views/tasks."""

    user = models.ForeignKey(User, on_delete=models.CASCADE, db_index=True)
    character_id = models.BigIntegerField(db_index=True)
    # ESI asset item_id (needed to follow container parent chains).
    item_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    # Raw ESI location_id (may point to a container item_id).
    raw_location_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    location_id = models.BigIntegerField(db_index=True)
    location_flag = models.CharField(max_length=50, blank=True, db_index=True)
    type_id = models.BigIntegerField(db_index=True)
    set_name = models.CharField(max_length=255, blank=True)
    quantity = models.BigIntegerField(default=0)
    is_singleton = models.BooleanField(default=False)
    is_blueprint = models.BooleanField(default=False)
    synced_at = models.DateTimeField(default=timezone.now, db_index=True)

    class Meta:
        verbose_name = "Cached Character Asset"
        verbose_name_plural = "Cached Character Assets"
        default_permissions = ()
        db_table = "indy_hub_char_assets"
        indexes = [
            models.Index(fields=["user", "character_id"], name="cca_user_char_idx"),
            models.Index(fields=["user", "location_id"], name="cca_user_loc_idx"),
            models.Index(fields=["user", "type_id"], name="cca_user_type_idx"),
            models.Index(fields=["user", "item_id"], name="cca_user_item_idx"),
        ]

    def __str__(self):
        return (
            f"User {self.user_id} char {self.character_id} asset {self.type_id} "
            f"@ {self.location_id} ({self.location_flag})"
        )


class CachedStructureName(models.Model):
    """Cached structure names to avoid repeated ESI lookups."""

    structure_id = models.BigIntegerField(primary_key=True)
    name = models.CharField(max_length=255)
    last_resolved = models.DateTimeField(default=timezone.now)

    class Meta:
        verbose_name = "Cached Structure Name"
        verbose_name_plural = "Cached Structure Names"
        default_permissions = ()

    def __str__(self):
        return f"{self.structure_id}: {self.name}"


class MaterialExchangeStock(models.Model):
    """
    Cached stock levels from corporation assets (ESI).
    Refreshed on-demand via Celery task.
    Single source of truth for Buyback inventory.
    """

    config = models.ForeignKey(
        MaterialExchangeConfig, on_delete=models.CASCADE, related_name="stock_items"
    )
    type_id = models.IntegerField(help_text=_("EVE item type ID"))
    type_name = models.CharField(max_length=255, blank=True, db_index=True)
    quantity = models.BigIntegerField(default=0)
    source_structure_ids = models.JSONField(
        blank=True,
        default=list,
        help_text=_("Buy structure IDs where this stock type currently exists."),
    )
    source_structure_names = models.JSONField(
        blank=True,
        default=list,
        help_text=_(
            "Cached buy structure names aligned with source_structure_ids (same order)."
        ),
    )

    # Pricing cache (from Jita via Fuzzwork)
    jita_buy_price = models.DecimalField(
        max_digits=20, decimal_places=2, default=0, blank=True
    )
    jita_sell_price = models.DecimalField(
        max_digits=20, decimal_places=2, default=0, blank=True
    )
    last_price_update = models.DateTimeField(blank=True, null=True)

    # Audit trail
    created_at = models.DateTimeField(default=timezone.now, editable=False)
    updated_at = models.DateTimeField(auto_now=True)
    last_stock_sync = models.DateTimeField(
        blank=True, null=True, help_text=_("When this item's quantity was last synced")
    )

    class Meta:
        verbose_name = _("Buyback Stock")
        verbose_name_plural = _("Buyback Stock")
        default_permissions = ()
        unique_together = ("config", "type_id")
        indexes = [
            models.Index(fields=["type_id"]),
            models.Index(fields=["config", "type_id"]),
            models.Index(fields=["config", "quantity"], name="mes_config_qty_idx"),
            models.Index(fields=["config", "updated_at"], name="mes_config_upd_idx"),
            models.Index(fields=["type_name"], name="mes_typename_idx"),
        ]

    def __str__(self):
        return f"{self.type_name or self.type_id} x{self.quantity}"

    @property
    def sell_price_to_member(self):
        """Price when member buys FROM hub (base price + buy_markup)."""
        if not self.config:
            return 0
        from .utils.material_exchange_pricing import (
            compute_sell_price_to_member,
        )

        return compute_sell_price_to_member(
            config=self.config,
            jita_buy=self.jita_buy_price or 0,
            jita_sell=self.jita_sell_price or 0,
        )

    @property
    def buy_price_from_member(self):
        """Price when member sells TO hub (base price + sell_markup)."""
        if not self.config:
            return 0
        from .utils.material_exchange_pricing import (
            compute_buy_price_from_member,
        )

        return compute_buy_price_from_member(
            config=self.config,
            jita_buy=self.jita_buy_price or 0,
            jita_sell=self.jita_sell_price or 0,
        )


class MaterialExchangeDailySnapshot(models.Model):
    """Daily saved Buyback holdings snapshot for history charts."""

    corporation_id = models.BigIntegerField(db_index=True)
    wallet_division = models.IntegerField(
        validators=[MinValueValidator(1), MaxValueValidator(7)]
    )
    snapshot_date = models.DateField(db_index=True)

    inventory_market_value = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        default=0,
    )
    inventory_item_count = models.BigIntegerField(default=0)
    inventory_type_count = models.IntegerField(default=0)
    inventory_priced_type_count = models.IntegerField(default=0)
    inventory_location_count = models.IntegerField(default=0)
    inventory_hangar_count = models.IntegerField(default=0)

    wallet_balance = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
    )
    wallet_balance_available = models.BooleanField(default=False)
    total_asset_value = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
    )
    assets_scope_missing = models.BooleanField(default=False)

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Buyback Daily Snapshot")
        verbose_name_plural = _("Buyback Daily Snapshots")
        default_permissions = ()
        ordering = ["snapshot_date", "corporation_id", "wallet_division"]
        constraints = [
            models.UniqueConstraint(
                fields=["corporation_id", "wallet_division", "snapshot_date"],
                name="me_daily_snapshot_unique_scope",
            )
        ]
        indexes = [
            models.Index(
                fields=["corporation_id", "wallet_division", "snapshot_date"],
                name="me_daily_snapshot_scope_idx",
            ),
            models.Index(
                fields=["snapshot_date"],
                name="me_daily_snapshot_date_idx",
            ),
        ]

    def __str__(self):
        return (
            f"Buyback snapshot corp {self.corporation_id} "
            f"wallet {self.wallet_division} @ {self.snapshot_date}"
        )


class MaterialExchangeSellOrder(models.Model):
    """
    A member wants to sell materials TO the corp hub.
    One order can contain multiple items (materials).

    Workflow:
    1. User creates sell order in Auth
    2. User creates contract in-game
    3. Auth validates contract against sell order
    4. Corporation accepts contract
    """

    class Status(models.TextChoices):
        DRAFT = "draft", _("Order Created - Awaiting Contract")
        AWAITING_VALIDATION = "awaiting_validation", _("Awaiting Auth Validation")
        ANOMALY = "anomaly", _("Anomaly - Waiting User/Admin Action")
        ANOMALY_REJECTED = "anomaly_rejected", _(
            "Anomaly - Contract Refused In-Game (Redo Required)"
        )
        VALIDATED = "validated", _("Validated - Awaiting Contract Accept")
        COMPLETED = "completed", _("Completed")
        REJECTED = "rejected", _("Rejected")
        CANCELLED = "cancelled", _("Cancelled")

    config = models.ForeignKey(
        MaterialExchangeConfig,
        on_delete=models.CASCADE,
        related_name="sell_orders",
    )
    seller = models.ForeignKey(
        User, on_delete=models.CASCADE, related_name="material_sell_orders"
    )

    status = models.CharField(
        max_length=30, choices=Status.choices, default=Status.DRAFT
    )

    # ESI Contract tracking
    esi_contract_id = models.BigIntegerField(
        null=True,
        blank=True,
        db_index=True,
        help_text=_("ESI contract ID for this sell order"),
    )
    contract_validated_at = models.DateTimeField(
        null=True,
        blank=True,
        help_text=_("When the contract was validated against this order"),
    )

    # Approval/processing
    approved_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="approved_sell_orders",
    )
    approved_at = models.DateTimeField(null=True, blank=True)

    status_before_rejection = models.CharField(
        max_length=30,
        blank=True,
        help_text=_(
            "Previous status restored when an accidental rejection is reopened."
        ),
    )

    payment_verified_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="verified_sell_payments",
    )
    payment_verified_at = models.DateTimeField(null=True, blank=True)
    payment_journal_ref = models.CharField(
        max_length=255,
        blank=True,
        help_text=_("ESI wallet journal ref ID if verified"),
    )

    order_reference = models.CharField(
        max_length=50,
        unique=True,
        blank=True,
        db_index=True,
        help_text=_("Unique order reference (INDY-{id}) for contract matching"),
    )
    source_location_id = models.BigIntegerField(
        null=True,
        blank=True,
        help_text=_("Location ID selected by the seller when creating this order."),
    )
    source_location_name = models.CharField(
        max_length=255,
        blank=True,
        help_text=_("Location name selected by the seller when creating this order."),
    )

    rounded_total_price = models.DecimalField(
        max_digits=20,
        decimal_places=0,
        null=True,
        blank=True,
        help_text=_("Rounded total price for contract (ceil to whole ISK)"),
    )

    notes = models.TextField(blank=True)

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Buyback Sell Order")
        verbose_name_plural = _("Buyback Sell Orders")
        default_permissions = ()
        ordering = ["-created_at"]
        indexes = [
            models.Index(fields=["status", "-created_at"]),
            models.Index(fields=["seller", "-created_at"]),
            models.Index(fields=["esi_contract_id"]),
        ]

    def __str__(self):
        return f"Sell #{self.id}: {self.seller.username} ({self.items.count()} items)"

    def save(self, *args, **kwargs):
        """Auto-generate unique order reference if not set."""
        if not self.order_reference:
            # Generate a unique reference
            max_attempts = 100
            for _attempt in range(max_attempts):
                reference = generate_order_reference()
                if not MaterialExchangeSellOrder.objects.filter(
                    order_reference=reference
                ).exists():
                    self.order_reference = reference
                    break
            else:
                # Fallback: use ID if we can't generate unique after max_attempts
                super().save(*args, **kwargs)
                self.order_reference = f"INDY-{self.id:010d}"
                super().save(update_fields=["order_reference"])
                return

        super().save(*args, **kwargs)

    @property
    def total_price(self):
        """Rounded total price (ceil to whole ISK) for contract matching."""
        if self.rounded_total_price is not None:
            return self.rounded_total_price
        total = sum(
            (item.total_price for item in self.items.all()),
            Decimal("0"),
        )
        return total.quantize(Decimal("1"), rounding=ROUND_CEILING)

    @property
    def raw_total_price(self):
        """Unrounded total price based on items."""
        return sum(
            (item.total_price for item in self.items.all()),
            Decimal("0"),
        )

    def update_rounded_total_price(self, save: bool = True) -> Decimal:
        """Recalculate and optionally persist the rounded total price."""
        rounded = self.raw_total_price.quantize(Decimal("1"), rounding=ROUND_CEILING)
        self.rounded_total_price = rounded
        if save:
            self.save(update_fields=["rounded_total_price", "updated_at"])
        return rounded

    @property
    def total_quantity(self):
        """Total quantity across all items"""
        return sum(item.quantity for item in self.items.all())

    @property
    def esi_contract_validated(self):
        """All items in order are validated"""
        items = self.items.all()
        if not items.exists():
            return False
        return all(item.esi_contract_validated for item in items)

    @property
    def esi_validation_checked_at(self):
        """Most recent validation check time"""
        latest = self.items.all().order_by("-esi_validation_checked_at").first()
        return latest.esi_validation_checked_at if latest else None


class MaterialExchangeSellOrderItem(models.Model):
    """
    Individual item in a sell order.
    """

    order = models.ForeignKey(
        MaterialExchangeSellOrder,
        on_delete=models.CASCADE,
        related_name="items",
    )
    type_id = models.IntegerField(help_text=_("Material type ID"))
    type_name = models.CharField(max_length=255, blank=True)
    quantity = models.BigIntegerField(validators=[MinValueValidator(1)])

    # Pricing snapshot at order creation
    unit_price = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        help_text=_("Price per unit corp pays to member (Jita Buy + markup)"),
    )
    total_price = models.DecimalField(max_digits=20, decimal_places=2)

    # ESI contract validation
    esi_contract_id = models.BigIntegerField(
        null=True,
        blank=True,
        help_text=_("ESI contract ID for this item"),
    )
    esi_contract_validated = models.BooleanField(
        default=False,
        help_text=_("Whether ESI validation confirmed this item in contract"),
    )
    esi_validation_checked_at = models.DateTimeField(
        null=True,
        blank=True,
        help_text=_("Last time ESI contract was validated for this item"),
    )

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Buyback Sell Order Item")
        verbose_name_plural = _("Buyback Sell Order Items")
        default_permissions = ()
        ordering = ["created_at"]
        indexes = [
            models.Index(fields=["type_id"]),
            models.Index(fields=["order"]),
        ]

    def __str__(self):
        return f"SellItem #{self.id}: {self.type_name} x{self.quantity}"


class MaterialExchangeBuyOrder(models.Model):
    """
    A member wants to buy materials FROM the corp hub.
    One order can contain multiple items (materials).

    Workflow:
    1. User creates buy order in Auth
    2. Corporation creates contract in-game to user
    3. Auth validates contract against buy order
    4. User accepts contract
    """

    class Status(models.TextChoices):
        DRAFT = "draft", _("Order Created - Awaiting Contract")
        AWAITING_VALIDATION = "awaiting_validation", _("Awaiting Auth Validation")
        ANOMALY = "anomaly", _("Anomaly - Waiting User/Admin Action")
        VALIDATED = "validated", _("Validated - Awaiting User Accept")
        COMPLETED = "completed", _("Completed")
        REJECTED = "rejected", _("Rejected")
        CANCELLED = "cancelled", _("Cancelled")

    config = models.ForeignKey(
        MaterialExchangeConfig,
        on_delete=models.CASCADE,
        related_name="buy_orders",
    )
    buyer = models.ForeignKey(
        User, on_delete=models.CASCADE, related_name="material_buy_orders"
    )

    recipient_character_id = models.BigIntegerField(
        null=True,
        blank=True,
        db_index=True,
        help_text=_("Validated character selected to receive the contract."),
    )
    recipient_character_name = models.CharField(
        max_length=255,
        blank=True,
        help_text=_("Character name captured when the order was created."),
    )

    status = models.CharField(
        max_length=30, choices=Status.choices, default=Status.DRAFT
    )

    # ESI Contract tracking
    esi_contract_id = models.BigIntegerField(
        null=True,
        blank=True,
        db_index=True,
        help_text=_("ESI contract ID for this buy order"),
    )
    contract_validated_at = models.DateTimeField(
        null=True,
        blank=True,
        help_text=_("When the contract was validated against this order"),
    )

    # Approval/processing
    approved_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="approved_buy_orders",
    )
    approved_at = models.DateTimeField(null=True, blank=True)

    status_before_rejection = models.CharField(
        max_length=30,
        blank=True,
        help_text=_(
            "Previous status restored when an accidental rejection is reopened."
        ),
    )

    delivered_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="delivered_buy_orders",
    )
    delivered_at = models.DateTimeField(null=True, blank=True)
    delivery_method = models.CharField(
        max_length=50,
        blank=True,
        choices=[
            ("contract", _("Contract")),
            ("trade", _("Direct Trade")),
            ("hangar", _("Corp Hangar Access")),
        ],
    )

    order_reference = models.CharField(
        max_length=50,
        unique=True,
        blank=True,
        db_index=True,
        help_text=_("Unique order reference (INDY-{id}) for contract matching"),
    )
    source_location_id = models.BigIntegerField(
        null=True,
        blank=True,
        help_text=_("Resolved buy location ID selected for this order."),
    )
    source_location_name = models.CharField(
        max_length=255,
        blank=True,
        help_text=_("Resolved buy location name selected for this order."),
    )

    rounded_total_price = models.DecimalField(
        max_digits=20,
        decimal_places=0,
        null=True,
        blank=True,
        help_text=_("Rounded total price for contract (ceil to whole ISK)"),
    )

    notes = models.TextField(blank=True)

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Buyback Buy Order")
        verbose_name_plural = _("Buyback Buy Orders")
        default_permissions = ()
        ordering = ["-created_at"]
        indexes = [
            models.Index(fields=["status", "-created_at"]),
            models.Index(fields=["buyer", "-created_at"]),
            models.Index(fields=["esi_contract_id"]),
        ]

    def __str__(self):
        return f"Buy #{self.id}: {self.buyer.username} ({self.items.count()} items)"

    def save(self, *args, **kwargs):
        """Auto-generate unique order reference if not set."""
        if not self.order_reference:
            # Generate a unique reference
            max_attempts = 100
            for _attempt in range(max_attempts):
                reference = generate_order_reference()
                if not MaterialExchangeBuyOrder.objects.filter(
                    order_reference=reference
                ).exists():
                    self.order_reference = reference
                    break
            else:
                # Fallback: use ID if we can't generate unique after max_attempts
                super().save(*args, **kwargs)
                self.order_reference = f"INDY-{self.id:010d}"
                super().save(update_fields=["order_reference"])
                return

        super().save(*args, **kwargs)

    @property
    def total_price(self):
        """Rounded total price (ceil to whole ISK) for contract matching."""
        if self.rounded_total_price is not None:
            return self.rounded_total_price
        total = sum(
            (item.total_price for item in self.items.all()),
            Decimal("0"),
        )
        return total.quantize(Decimal("1"), rounding=ROUND_CEILING)

    @property
    def raw_total_price(self):
        """Unrounded total price based on items."""
        return sum(
            (item.total_price for item in self.items.all()),
            Decimal("0"),
        )

    def update_rounded_total_price(self, save: bool = True) -> Decimal:
        """Recalculate and optionally persist the rounded total price."""
        rounded = self.raw_total_price.quantize(Decimal("1"), rounding=ROUND_CEILING)
        self.rounded_total_price = rounded
        if save:
            self.save(update_fields=["rounded_total_price", "updated_at"])
        return rounded

    @property
    def total_quantity(self):
        """Total quantity across all items"""
        return sum(item.quantity for item in self.items.all())

    @property
    def esi_contract_validated(self):
        """All items in order are validated"""
        items = self.items.all()
        if not items.exists():
            return False
        return all(item.esi_contract_validated for item in items)

    @property
    def esi_validation_checked_at(self):
        """Most recent validation check time"""
        latest = self.items.all().order_by("-esi_validation_checked_at").first()
        return latest.esi_validation_checked_at if latest else None


class MaterialExchangeBuyOrderItem(models.Model):
    """
    Individual item in a buy order.
    """

    order = models.ForeignKey(
        MaterialExchangeBuyOrder,
        on_delete=models.CASCADE,
        related_name="items",
    )
    type_id = models.IntegerField(help_text=_("Material type ID"))
    type_name = models.CharField(max_length=255, blank=True)
    quantity = models.BigIntegerField(validators=[MinValueValidator(1)])

    # Pricing snapshot at order creation
    unit_price = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        help_text=_("Price per unit member pays to corp (Jita Sell + markup)"),
    )
    total_price = models.DecimalField(max_digits=20, decimal_places=2)

    # Stock check at creation
    stock_available_at_creation = models.BigIntegerField(default=0)

    # ESI contract validation
    esi_contract_id = models.BigIntegerField(
        null=True,
        blank=True,
        help_text=_("ESI contract ID for this item"),
    )
    esi_contract_validated = models.BooleanField(
        default=False,
        help_text=_("Whether ESI validation confirmed this item in contract"),
    )
    esi_validation_checked_at = models.DateTimeField(
        null=True,
        blank=True,
        help_text=_("Last time ESI contract was validated for this item"),
    )

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Buyback Buy Order Item")
        verbose_name_plural = _("Buyback Buy Order Items")
        default_permissions = ()
        ordering = ["created_at"]
        indexes = [
            models.Index(fields=["type_id"]),
            models.Index(fields=["order"]),
        ]

    def __str__(self):
        return f"BuyItem #{self.id}: {self.type_name} x{self.quantity}"


class CapitalShipOrder(models.Model):
    """One-off capital hull order placed by a member."""

    class ShipClass(models.TextChoices):
        DREAD = "dread", _("Dreadnought")
        CARRIER = "carrier", _("Carrier")
        FAX = "fax", _("Force Auxiliary")
        SUPER = "super", _("Supercarrier")
        TITAN = "titan", _("Titan")
        FREIGHTER = "freighter", _("Freighter")
        JUMP_FREIGHTER = "jump_freighter", _("Jump Freighter")
        CAPITAL_INDY = "capital_indy", _("Capital Industrial")

    class Status(models.TextChoices):
        WAITING = "waiting", _("Waiting")
        GATHERING_MATERIALS = "gathering_materials", _("Gathering Materials")
        IN_PRODUCTION = "in_production", _("In Production")
        CONTRACT_CREATED = "contract_created", _("Contract Created")
        COMPLETED = "completed", _("Contract Completed")
        ANOMALY = "anomaly", _("Anomaly")
        REJECTED = "rejected", _("Rejected")
        CANCELLED = "cancelled", _("Cancelled")

    class Reason(models.TextChoices):
        NO_CAP = "no_cap", _(
            "I currently have no cap of this type and need one to be minimally combat effective."
        )
        ALT_NEEDS_CAP = "alt_needs_cap", _(
            "I currently have at least one cap of this type, but another pilot needs one to be minimally combat effective."
        )
        BACKUP = "backup", _(
            "I currently have at least one cap for all pilots. This order is for backup/reship/aux."
        )

    config = models.ForeignKey(
        MaterialExchangeConfig,
        on_delete=models.CASCADE,
        related_name="capital_ship_orders",
    )
    requester = models.ForeignKey(
        User,
        on_delete=models.CASCADE,
        related_name="capital_ship_orders",
    )

    ship_type_id = models.IntegerField(help_text=_("Requested hull type ID"))
    ship_type_name = models.CharField(max_length=255, blank=True)
    ship_class = models.CharField(max_length=16, choices=ShipClass.choices)
    reason = models.CharField(max_length=32, choices=Reason.choices)
    status = models.CharField(
        max_length=32,
        choices=Status.choices,
        default=Status.WAITING,
    )

    order_reference = models.CharField(
        max_length=32,
        unique=True,
        blank=True,
        db_index=True,
        help_text=_("Unique capital order reference (INDY-CAP-###)."),
    )
    esi_contract_id = models.BigIntegerField(
        null=True,
        blank=True,
        db_index=True,
        help_text=_("Matched ESI contract ID."),
    )
    in_production_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="capital_orders_set_in_production",
    )
    in_production_at = models.DateTimeField(null=True, blank=True)
    gathering_materials_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="capital_orders_set_gathering_materials",
    )
    gathering_materials_at = models.DateTimeField(null=True, blank=True)
    contract_created_at = models.DateTimeField(null=True, blank=True)
    contract_completed_at = models.DateTimeField(null=True, blank=True)
    # Internal-only guideline snapshot (auto-generated; non-binding).
    guideline_price_isk = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
    )
    guideline_price_source = models.CharField(max_length=32, blank=True)
    guideline_eta_min_days = models.PositiveIntegerField(null=True, blank=True)
    guideline_eta_max_days = models.PositiveIntegerField(null=True, blank=True)
    guideline_generated_at = models.DateTimeField(null=True, blank=True)
    lead_time_days = models.PositiveSmallIntegerField(default=0)
    # Admin proposal (non-binding until user confirms).
    offer_price_isk = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
    )
    offer_eta_min_days = models.PositiveIntegerField(null=True, blank=True)
    offer_eta_max_days = models.PositiveIntegerField(null=True, blank=True)
    offer_notes = models.TextField(blank=True)
    offer_updated_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="capital_orders_offer_updates",
    )
    offer_updated_at = models.DateTimeField(null=True, blank=True)
    # Binding agreement snapshot after user confirmation.
    user_offer_confirmed_at = models.DateTimeField(null=True, blank=True)
    user_offer_confirmed_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="capital_orders_user_offer_confirmations",
    )
    agreed_price_isk = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
    )
    likely_eta_min_days = models.PositiveIntegerField(null=True, blank=True)
    likely_eta_max_days = models.PositiveIntegerField(null=True, blank=True)
    agreement_locked_at = models.DateTimeField(null=True, blank=True)
    agreement_locked_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="capital_orders_locked_agreements",
    )
    # Optional tighter ETA after production starts.
    definitive_eta_min_days = models.PositiveIntegerField(null=True, blank=True)
    definitive_eta_max_days = models.PositiveIntegerField(null=True, blank=True)
    definitive_eta_updated_at = models.DateTimeField(null=True, blank=True)
    definitive_eta_updated_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="capital_orders_definitive_eta_updates",
    )
    # Tracks how long requester has been outside preapproved state.
    requester_preapproved_mismatch_since = models.DateTimeField(null=True, blank=True)
    upfront_payment_required = models.BooleanField(
        default=False,
        help_text=_("Whether upfront payment was required at time of order creation."),
    )
    upfront_payment_reason = models.TextField(
        blank=True,
        default="",
        help_text=_("The upfront payment reason at time of order creation."),
    )
    upfront_payment_refunds_allowed = models.BooleanField(
        default=False,
        help_text=_("Whether refunds are allowed if structure destroyed during build."),
    )
    upfront_payment_agreed_at = models.DateTimeField(
        null=True,
        blank=True,
        help_text=_(
            "When the user acknowledged and agreed to the upfront payment terms."
        ),
    )
    anomaly_reason = models.TextField(blank=True)
    notes = models.TextField(blank=True)

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Capital Ship Order")
        verbose_name_plural = _("Capital Ship Orders")
        default_permissions = ()
        ordering = ["-created_at"]
        indexes = [
            models.Index(
                fields=["status", "-created_at"],
                name="ih_capord_stat_cr_idx",
            ),
            models.Index(
                fields=["requester", "-created_at"],
                name="ih_capord_req_cr_idx",
            ),
            models.Index(
                fields=["esi_contract_id"],
                name="ih_capord_contract_idx",
            ),
        ]

    def __str__(self):
        return (
            f"Capital #{self.id}: {self.requester.username} - "
            f"{self.ship_type_name or self.ship_type_id}"
        )

    def save(self, *args, **kwargs):
        creating_without_reference = not self.pk and not self.order_reference
        super().save(*args, **kwargs)
        if creating_without_reference:
            self.order_reference = f"INDY-CAP-{int(self.id):03d}"
            super().save(update_fields=["order_reference", "updated_at"])

    @property
    def is_terminal(self) -> bool:
        return self.status in {
            self.Status.COMPLETED,
            self.Status.REJECTED,
            self.Status.CANCELLED,
        }

    @property
    def has_pending_offer_confirmation(self) -> bool:
        if self.offer_price_isk is None:
            return False
        if self.offer_eta_min_days is None or self.offer_eta_max_days is None:
            return False
        return self.user_offer_confirmed_at is None

    def ensure_chat(self):
        chat, _created = CapitalShipOrderChat.objects.get_or_create(
            order=self,
            defaults={"requester": self.requester},
        )
        return chat


class CapitalShipOrderChat(models.Model):
    class SenderRole(models.TextChoices):
        REQUESTER = "requester", _("Requester")
        ADMIN = "admin", _("Buyback Admin")
        SYSTEM = "system", _("System")

    order = models.OneToOneField(
        CapitalShipOrder,
        on_delete=models.CASCADE,
        related_name="chat",
    )
    requester = models.ForeignKey(
        User,
        on_delete=models.CASCADE,
        related_name="capital_order_chats_as_requester",
    )
    is_open = models.BooleanField(default=True)
    closed_reason = models.CharField(max_length=64, blank=True)
    closed_at = models.DateTimeField(null=True, blank=True)
    last_message_at = models.DateTimeField(null=True, blank=True)
    last_message_role = models.CharField(max_length=16, blank=True, null=True)
    requester_last_seen_at = models.DateTimeField(null=True, blank=True)
    admin_last_seen_at = models.DateTimeField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Capital Order Chat")
        verbose_name_plural = _("Capital Order Chats")
        default_permissions = ()
        indexes = [
            models.Index(fields=["order_id"], name="cap_chat_order_idx"),
            models.Index(fields=["requester_id"], name="cap_chat_req_idx"),
            models.Index(fields=["is_open", "updated_at"], name="cap_chat_state_idx"),
        ]

    def __str__(self):
        return f"Capital chat for order {self.order_id}"

    def role_for(self, user: User) -> str | None:
        if not user:
            return None
        if int(getattr(user, "id", 0) or 0) == int(self.requester_id):
            return self.SenderRole.REQUESTER
        if user.has_perm("indy_hub.can_manage_capital_orders") or user.has_perm(
            "indy_hub.can_build_capital_orders"
        ):
            return self.SenderRole.ADMIN
        return None

    def register_message(self, *, sender_role: str | None = None) -> None:
        now = timezone.now()
        updates = {"last_message_at": now, "updated_at": now}
        self.last_message_at = now
        self.updated_at = now

        if sender_role:
            updates["last_message_role"] = sender_role
            self.last_message_role = sender_role
            if sender_role == self.SenderRole.REQUESTER:
                self.requester_last_seen_at = now
                updates["requester_last_seen_at"] = now
            elif sender_role == self.SenderRole.ADMIN:
                self.admin_last_seen_at = now
                updates["admin_last_seen_at"] = now

        self.save(update_fields=list(updates.keys()))

    def mark_seen(self, role: str, *, force: bool = False) -> None:
        if role not in {self.SenderRole.REQUESTER, self.SenderRole.ADMIN}:
            return

        field = (
            "requester_last_seen_at"
            if role == self.SenderRole.REQUESTER
            else "admin_last_seen_at"
        )
        now = timezone.now()
        if force or not self.last_message_at:
            setattr(self, field, now)
            self.save(update_fields=[field, "updated_at"])
            return

        if self.last_message_role in {None, "", role, self.SenderRole.SYSTEM}:
            if getattr(self, field) is None:
                setattr(self, field, now)
                self.save(update_fields=[field, "updated_at"])
            return

        last_seen = getattr(self, field)
        if last_seen and last_seen >= self.last_message_at:
            return
        setattr(self, field, now)
        self.save(update_fields=[field, "updated_at"])

    def has_unread_for(self, role: str) -> bool:
        if role not in {self.SenderRole.REQUESTER, self.SenderRole.ADMIN}:
            return False
        if not self.last_message_at:
            return False
        if self.last_message_role in {None, "", role, self.SenderRole.SYSTEM}:
            return False
        last_seen = (
            self.requester_last_seen_at
            if role == self.SenderRole.REQUESTER
            else self.admin_last_seen_at
        )
        if not last_seen:
            return True
        return last_seen < self.last_message_at


class CapitalShipOrderMessage(models.Model):
    chat = models.ForeignKey(
        CapitalShipOrderChat,
        on_delete=models.CASCADE,
        related_name="messages",
    )
    sender = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="capital_order_messages",
    )
    sender_role = models.CharField(
        max_length=16,
        choices=CapitalShipOrderChat.SenderRole.choices,
    )
    content = models.TextField()
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        verbose_name = _("Capital Order Message")
        verbose_name_plural = _("Capital Order Messages")
        default_permissions = ()
        ordering = ["created_at", "id"]
        indexes = [
            models.Index(fields=["chat_id", "created_at"], name="cap_msg_chat_idx"),
        ]

    def __str__(self):
        return f"Capital message {self.id} in chat {self.chat_id}"

    def clean(self):
        super().clean()
        content = str(self.content or "").strip()
        if not content:
            raise ValidationError(_("Message content cannot be empty."))
        if len(content) > 2000:
            raise ValidationError(_("Message content cannot exceed 2000 characters."))
        self.content = content


class CapitalShipOrderEvent(models.Model):
    class EventType(models.TextChoices):
        OFFER_UPDATED = "offer_updated", _("Offer updated")
        OFFER_CONFIRMED_BY_USER = "offer_confirmed_by_user", _(
            "Offer confirmed by user"
        )
        OFFER_REJECTED_BY_USER = "offer_rejected_by_user", _("Offer rejected by user")
        STATUS_CHANGED = "status_changed", _("Status changed")
        AUTO_CANCELLED_STATE_MISMATCH = "auto_cancelled_state_mismatch", _(
            "Auto-cancelled due to requester state mismatch"
        )

    order = models.ForeignKey(
        CapitalShipOrder,
        on_delete=models.CASCADE,
        related_name="events",
    )
    event_type = models.CharField(max_length=64, choices=EventType.choices)
    actor = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="capital_order_events",
    )
    payload = models.JSONField(default=dict, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        verbose_name = _("Capital Order Event")
        verbose_name_plural = _("Capital Order Events")
        default_permissions = ()
        ordering = ["-created_at", "-id"]
        indexes = [
            models.Index(fields=["order_id", "created_at"], name="cap_evt_order_idx"),
            models.Index(fields=["event_type", "created_at"], name="cap_evt_type_idx"),
        ]

    def __str__(self):
        return f"{self.event_type} for order {self.order_id}"


class MaterialExchangeTransaction(models.Model):
    """
    Complete transaction log for finance reporting.
    Created when sell or buy order is completed.
    """

    class TransactionType(models.TextChoices):
        SELL = "sell", _("Member Sold to Hub")
        BUY = "buy", _("Member Bought from Hub")

    config = models.ForeignKey(
        MaterialExchangeConfig,
        on_delete=models.CASCADE,
        related_name="transactions",
    )
    transaction_type = models.CharField(max_length=10, choices=TransactionType.choices)

    # Link to original order
    sell_order = models.OneToOneField(
        MaterialExchangeSellOrder,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="transaction",
    )
    buy_order = models.OneToOneField(
        MaterialExchangeBuyOrder,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="transaction",
    )

    user = models.ForeignKey(
        User, on_delete=models.CASCADE, related_name="material_transactions"
    )
    type_id = models.IntegerField()
    type_name = models.CharField(max_length=255)
    quantity = models.BigIntegerField()
    unit_price = models.DecimalField(max_digits=20, decimal_places=2)
    total_price = models.DecimalField(max_digits=20, decimal_places=2)
    jita_buy_unit_price_snapshot = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_("Jita buy unit price snapshot at completion time."),
    )
    jita_sell_unit_price_snapshot = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_("Jita sell unit price snapshot at completion time."),
    )
    jita_split_unit_price_snapshot = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_("Midpoint of Jita buy/sell at completion time."),
    )
    jita_buy_total_value_snapshot = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_("quantity * Jita buy snapshot."),
    )
    jita_sell_total_value_snapshot = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_("quantity * Jita sell snapshot."),
    )
    jita_split_total_value_snapshot = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
        help_text=_("quantity * Jita split snapshot."),
    )

    completed_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        verbose_name = _("Buyback Transaction")
        verbose_name_plural = _("Buyback Transactions")
        default_permissions = ()
        ordering = ["-completed_at"]
        indexes = [
            models.Index(fields=["transaction_type", "-completed_at"]),
            models.Index(fields=["user", "-completed_at"]),
            models.Index(fields=["type_id", "-completed_at"]),
        ]

    def __str__(self):
        return f"{self.get_transaction_type_display()} #{self.id}: {self.user.username} - {self.type_name} x{self.quantity}"

    @staticmethod
    def _snapshot_price(raw_value) -> Decimal | None:
        try:
            value = Decimal(str(raw_value or 0)).quantize(Decimal("0.01"))
        except Exception:
            return None
        return value if value > 0 else None

    @classmethod
    def build_jita_snapshot(
        cls,
        *,
        config,
        type_id: int,
        quantity: int,
    ) -> dict[str, Decimal | None]:
        """Return Jita buy/sell/split snapshot fields for transaction creation."""
        try:
            qty = max(int(quantity or 0), 0)
        except (TypeError, ValueError):
            qty = 0

        stock_row = (
            MaterialExchangeStock.objects.filter(
                config=config,
                type_id=int(type_id),
            )
            .values("jita_buy_price", "jita_sell_price")
            .first()
        )
        if not stock_row:
            return {
                "jita_buy_unit_price_snapshot": None,
                "jita_sell_unit_price_snapshot": None,
                "jita_split_unit_price_snapshot": None,
                "jita_buy_total_value_snapshot": None,
                "jita_sell_total_value_snapshot": None,
                "jita_split_total_value_snapshot": None,
            }

        jita_buy = cls._snapshot_price(stock_row.get("jita_buy_price"))
        jita_sell = cls._snapshot_price(stock_row.get("jita_sell_price"))
        if jita_buy is not None and jita_sell is not None:
            jita_split = ((jita_buy + jita_sell) / Decimal("2")).quantize(
                Decimal("0.01")
            )
        elif jita_buy is not None:
            jita_split = jita_buy
        elif jita_sell is not None:
            jita_split = jita_sell
        else:
            jita_split = None

        quantity_decimal = Decimal(str(qty))

        def _total(price: Decimal | None) -> Decimal | None:
            if price is None:
                return None
            return (price * quantity_decimal).quantize(Decimal("0.01"))

        return {
            "jita_buy_unit_price_snapshot": jita_buy,
            "jita_sell_unit_price_snapshot": jita_sell,
            "jita_split_unit_price_snapshot": jita_split,
            "jita_buy_total_value_snapshot": _total(jita_buy),
            "jita_sell_total_value_snapshot": _total(jita_sell),
            "jita_split_total_value_snapshot": _total(jita_split),
        }


class ReprocessingServiceProfile(models.Model):
    """Character-based reprocessing profile published by a user."""

    class ApprovalStatus(models.TextChoices):
        PENDING = "pending", _("Pending approval")
        APPROVED = "approved", _("Approved")
        REJECTED = "rejected", _("Rejected")

    user = models.ForeignKey(
        User,
        on_delete=models.CASCADE,
        related_name="reprocessing_profiles",
    )
    character_id = models.BigIntegerField(unique=True, db_index=True)
    character_name = models.CharField(max_length=255, blank=True)
    corporation_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    corporation_name = models.CharField(max_length=255, blank=True)
    alliance_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    alliance_name = models.CharField(max_length=255, blank=True)
    selected_corporation_id = models.BigIntegerField(
        null=True,
        blank=True,
        help_text=_("Corporation context used to discover alliance structures."),
    )

    approval_status = models.CharField(
        max_length=16,
        choices=ApprovalStatus.choices,
        default=ApprovalStatus.PENDING,
        db_index=True,
    )
    reviewed_by = models.ForeignKey(
        User,
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="reviewed_reprocessing_profiles",
    )
    reviewed_at = models.DateTimeField(null=True, blank=True)
    review_notes = models.TextField(blank=True)

    is_available = models.BooleanField(
        default=False,
        help_text=_("If enabled, this reprocessor accepts new requests."),
    )
    admin_force_unavailable = models.BooleanField(
        default=False,
        help_text=_(
            "When enabled by a Buyback admin, the reprocessor cannot self-enable availability."
        ),
    )
    margin_percent = models.DecimalField(
        max_digits=6,
        decimal_places=2,
        default=Decimal("5.00"),
        validators=[MinValueValidator(Decimal("0")), MaxValueValidator(Decimal("100"))],
        help_text=_("Reward percentage based on Jita sell value of refined outputs."),
    )

    selected_clone_id = models.BigIntegerField(null=True, blank=True)
    selected_clone_label = models.CharField(max_length=255, blank=True)
    selected_implant_type_ids = models.JSONField(default=list, blank=True)
    selected_implant_names = models.JSONField(default=list, blank=True)
    beancounter_bonus_percent = models.DecimalField(
        max_digits=6,
        decimal_places=3,
        default=Decimal("0.000"),
        help_text=_("Implant reprocessing bonus percentage."),
    )

    reprocessing_skill_level = models.PositiveSmallIntegerField(default=0)
    reprocessing_efficiency_level = models.PositiveSmallIntegerField(default=0)
    processing_skill_level = models.PositiveSmallIntegerField(default=0)
    skill_levels = models.JSONField(default=dict, blank=True)

    structure_id = models.BigIntegerField(default=0, db_index=True)
    structure_name = models.CharField(max_length=255, blank=True)
    structure_type_id = models.IntegerField(null=True, blank=True)
    structure_type_name = models.CharField(max_length=255, blank=True)
    structure_location_name = models.CharField(max_length=255, blank=True)
    structure_bonus_percent = models.DecimalField(
        max_digits=6,
        decimal_places=3,
        default=Decimal("0.000"),
    )
    rig_profile_key = models.CharField(max_length=80, blank=True)
    rig_profile_name = models.CharField(max_length=255, blank=True)
    rig_bonus_percent = models.DecimalField(
        max_digits=6,
        decimal_places=3,
        default=Decimal("0.000"),
    )
    estimated_yield_percent = models.DecimalField(
        max_digits=6,
        decimal_places=3,
        default=Decimal("0.000"),
        help_text=_("Estimated net reprocessing yield percentage for listing sort."),
    )

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Reprocessing Service Profile")
        verbose_name_plural = _("Reprocessing Service Profiles")
        default_permissions = ()
        indexes = [
            models.Index(fields=["approval_status", "is_available"]),
            models.Index(fields=["character_name"]),
            models.Index(fields=["estimated_yield_percent", "margin_percent"]),
        ]

    def __str__(self):
        return f"{self.character_name or self.character_id} ({self.get_approval_status_display()})"

    @property
    def is_approved(self) -> bool:
        return self.approval_status == self.ApprovalStatus.APPROVED

    def save(self, *args, **kwargs):
        if self.approval_status != self.ApprovalStatus.APPROVED:
            self.is_available = False
        if self.admin_force_unavailable:
            self.is_available = False
        super().save(*args, **kwargs)


class ReprocessingServiceRequest(models.Model):
    """Customer request lifecycle for character-based reprocessing service."""

    class Status(models.TextChoices):
        REQUEST_SUBMITTED = "request_submitted", _("Request submitted")
        AWAITING_INBOUND_CONTRACT = "awaiting_inbound_contract", _(
            "Awaiting inbound contract"
        )
        INBOUND_CONTRACT_VERIFIED = "inbound_contract_verified", _(
            "Inbound contract verified"
        )
        PROCESSING = "processing", _("Processing")
        AWAITING_RETURN_CONTRACT = "awaiting_return_contract", _(
            "Awaiting return contract"
        )
        COMPLETED = "completed", _("Completed")
        DISPUTED = "disputed", _("Disputed")
        CANCELLED = "cancelled", _("Cancelled")

    request_reference = models.CharField(
        max_length=64,
        unique=True,
        blank=True,
        db_index=True,
    )
    requester = models.ForeignKey(
        User,
        on_delete=models.CASCADE,
        related_name="reprocessing_requests",
    )
    requester_character_id = models.BigIntegerField(null=True, blank=True)
    requester_character_name = models.CharField(max_length=255, blank=True)

    processor_profile = models.ForeignKey(
        ReprocessingServiceProfile,
        on_delete=models.PROTECT,
        related_name="requests",
    )
    processor_user = models.ForeignKey(
        User,
        on_delete=models.PROTECT,
        related_name="processor_reprocessing_requests",
    )
    processor_character_id = models.BigIntegerField(db_index=True)
    processor_character_name = models.CharField(max_length=255, blank=True)

    status = models.CharField(
        max_length=40,
        choices=Status.choices,
        default=Status.REQUEST_SUBMITTED,
        db_index=True,
    )

    structure_id = models.BigIntegerField(default=0)
    structure_name = models.CharField(max_length=255, blank=True)
    structure_type_name = models.CharField(max_length=255, blank=True)
    structure_location_name = models.CharField(max_length=255, blank=True)

    margin_percent_snapshot = models.DecimalField(
        max_digits=6,
        decimal_places=2,
        default=Decimal("0.00"),
    )
    estimated_yield_percent_snapshot = models.DecimalField(
        max_digits=6,
        decimal_places=3,
        default=Decimal("0.000"),
    )
    estimated_output_value = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        default=Decimal("0.00"),
    )
    reward_isk = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        default=Decimal("0.00"),
    )
    tolerance_percent = models.DecimalField(
        max_digits=5,
        decimal_places=2,
        default=Decimal("1.00"),
        validators=[MinValueValidator(Decimal("0")), MaxValueValidator(Decimal("5"))],
    )

    inbound_contract_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    inbound_contract_verified_at = models.DateTimeField(null=True, blank=True)
    return_contract_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    return_contract_verified_at = models.DateTimeField(null=True, blank=True)

    notes = models.TextField(blank=True)
    dispute_reason = models.TextField(blank=True)
    cancelled_at = models.DateTimeField(null=True, blank=True)
    completed_at = models.DateTimeField(null=True, blank=True)

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Reprocessing Service Request")
        verbose_name_plural = _("Reprocessing Service Requests")
        default_permissions = ()
        ordering = ["-created_at"]
        indexes = [
            models.Index(fields=["status", "-created_at"]),
            models.Index(fields=["requester", "-created_at"]),
            models.Index(fields=["processor_user", "-created_at"]),
        ]

    def __str__(self):
        return f"{self.request_reference or self.id} ({self.get_status_display()})"

    @property
    def is_terminal(self) -> bool:
        return self.status in {
            self.Status.COMPLETED,
            self.Status.CANCELLED,
            self.Status.DISPUTED,
        }

    def save(self, *args, **kwargs):
        if not self.request_reference:
            max_attempts = 100
            for _attempt in range(max_attempts):
                reference = generate_reprocessing_reference()
                if not ReprocessingServiceRequest.objects.filter(
                    request_reference=reference
                ).exists():
                    self.request_reference = reference
                    break
            else:
                super().save(*args, **kwargs)
                self.request_reference = f"REPROCESSING-{self.id:010d}"
                super().save(update_fields=["request_reference"])
                return
        super().save(*args, **kwargs)


class ReprocessingServiceRequestItem(models.Model):
    """Requested source items to be reprocessed."""

    request = models.ForeignKey(
        ReprocessingServiceRequest,
        on_delete=models.CASCADE,
        related_name="items",
    )
    type_id = models.IntegerField(db_index=True)
    type_name = models.CharField(max_length=255, blank=True)
    quantity = models.BigIntegerField(validators=[MinValueValidator(1)])

    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("Reprocessing Request Item")
        verbose_name_plural = _("Reprocessing Request Items")
        default_permissions = ()
        unique_together = ("request", "type_id")
        indexes = [
            models.Index(fields=["request", "type_id"]),
        ]

    def __str__(self):
        return f"{self.type_name or self.type_id} x{self.quantity}"


class ReprocessingServiceRequestOutput(models.Model):
    """Expected refined outputs for a reprocessing request."""

    request = models.ForeignKey(
        ReprocessingServiceRequest,
        on_delete=models.CASCADE,
        related_name="expected_outputs",
    )
    type_id = models.IntegerField(db_index=True)
    type_name = models.CharField(max_length=255, blank=True)
    expected_quantity = models.BigIntegerField(default=0)
    actual_quantity = models.BigIntegerField(null=True, blank=True)
    estimated_unit_price = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
    )
    estimated_total_value = models.DecimalField(
        max_digits=20,
        decimal_places=2,
        null=True,
        blank=True,
    )

    class Meta:
        verbose_name = _("Reprocessing Request Output")
        verbose_name_plural = _("Reprocessing Request Outputs")
        default_permissions = ()
        unique_together = ("request", "type_id")
        indexes = [
            models.Index(fields=["request", "type_id"]),
        ]

    def __str__(self):
        return (
            f"{self.type_name or self.type_id}: " f"{self.expected_quantity} expected"
        )


class ESIContract(models.Model):
    """
    Cached ESI corporation contracts for Buyback validation.
    Synced periodically to avoid excessive ESI calls.
    """

    # ESI contract data
    contract_id = models.BigIntegerField(unique=True, primary_key=True)
    issuer_id = models.BigIntegerField(db_index=True)
    issuer_corporation_id = models.BigIntegerField()
    assignee_id = models.BigIntegerField(db_index=True)
    acceptor_id = models.BigIntegerField(default=0)

    # Contract details
    contract_type = models.CharField(max_length=50, db_index=True)
    status = models.CharField(max_length=50, db_index=True)
    title = models.TextField(blank=True)

    # Locations
    start_location_id = models.BigIntegerField(blank=True, null=True)
    end_location_id = models.BigIntegerField(blank=True, null=True)

    # Pricing
    price = models.DecimalField(max_digits=20, decimal_places=2, default=0)
    reward = models.DecimalField(max_digits=20, decimal_places=2, default=0)
    collateral = models.DecimalField(max_digits=20, decimal_places=2, default=0)

    # Timestamps from ESI
    date_issued = models.DateTimeField()
    date_expired = models.DateTimeField()
    date_accepted = models.DateTimeField(blank=True, null=True)
    date_completed = models.DateTimeField(blank=True, null=True)

    # Tracking
    corporation_id = models.BigIntegerField(
        db_index=True, help_text="Corporation this contract belongs to"
    )
    last_synced = models.DateTimeField(auto_now=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        verbose_name = _("ESI Contract")
        verbose_name_plural = _("ESI Contracts")
        default_permissions = ()
        ordering = ["-date_issued"]
        indexes = [
            models.Index(fields=["corporation_id", "status", "contract_type"]),
            models.Index(fields=["issuer_id", "status"]),
            models.Index(fields=["acceptor_id", "contract_type"]),
            models.Index(fields=["-date_issued"]),
        ]

    def __str__(self):
        return f"Contract {self.contract_id}: {self.contract_type} ({self.status})"


class ESIContractItem(models.Model):
    """
    Items within an ESI contract.
    Linked to ESIContract for validation purposes.
    """

    contract = models.ForeignKey(
        ESIContract,
        on_delete=models.CASCADE,
        related_name="items",
    )
    record_id = models.BigIntegerField(help_text="ESI record_id for this item")
    type_id = models.IntegerField(db_index=True)
    quantity = models.BigIntegerField()
    raw_quantity = models.IntegerField(
        null=True,
        blank=True,
        help_text="Raw quantity from ESI; -1 or -2 indicates item is inside a container",
    )
    is_included = models.BooleanField(
        default=False, help_text="Item is given by issuer"
    )
    is_singleton = models.BooleanField(default=False)

    last_synced = models.DateTimeField(auto_now=True)

    class Meta:
        verbose_name = _("ESI Contract Item")
        verbose_name_plural = _("ESI Contract Items")
        default_permissions = ()
        unique_together = [["contract", "record_id"]]
        indexes = [
            models.Index(fields=["contract", "type_id"]),
            models.Index(fields=["type_id", "is_included"]),
        ]

    def __str__(self):
        return f"Contract {self.contract_id} - Item {self.type_id} x{self.quantity}"


class PublicJitaContract(models.Model):
    """Cached public contracts scoped to Jita for blueprint-copy discovery."""

    contract_id = models.BigIntegerField(primary_key=True, unique=True)
    region_id = models.IntegerField(default=10000002, db_index=True)

    contract_type = models.CharField(max_length=50, db_index=True, blank=True)
    status = models.CharField(max_length=50, db_index=True, blank=True)
    title = models.TextField(blank=True)

    issuer_id = models.BigIntegerField(default=0, db_index=True)
    issuer_corporation_id = models.BigIntegerField(default=0)
    for_corporation = models.BooleanField(default=False)

    start_location_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    end_location_id = models.BigIntegerField(null=True, blank=True, db_index=True)
    is_jita = models.BooleanField(default=False, db_index=True)

    price = models.DecimalField(max_digits=20, decimal_places=2, default=0)
    reward = models.DecimalField(max_digits=20, decimal_places=2, default=0)
    collateral = models.DecimalField(max_digits=20, decimal_places=2, default=0)
    buyout = models.DecimalField(max_digits=20, decimal_places=2, default=0)

    date_issued = models.DateTimeField(null=True, blank=True, db_index=True)
    date_expired = models.DateTimeField(null=True, blank=True, db_index=True)

    is_active = models.BooleanField(default=True, db_index=True)
    last_seen_at = models.DateTimeField(default=timezone.now, db_index=True)
    last_synced = models.DateTimeField(auto_now=True, db_index=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        verbose_name = _("Public Jita Contract")
        verbose_name_plural = _("Public Jita Contracts")
        default_permissions = ()
        ordering = ["-date_issued", "-contract_id"]
        indexes = [
            models.Index(fields=["is_active", "date_expired"]),
            models.Index(fields=["region_id", "is_jita", "is_active"]),
            models.Index(fields=["contract_type", "status", "is_jita"]),
            models.Index(fields=["last_seen_at"]),
            models.Index(fields=["-date_issued"]),
        ]

    def __str__(self):
        return f"Public contract {self.contract_id} ({self.contract_type or 'unknown'})"


class PublicJitaContractItem(models.Model):
    """Cached items for PublicJitaContract rows."""

    contract = models.ForeignKey(
        PublicJitaContract,
        on_delete=models.CASCADE,
        related_name="items",
    )
    record_id = models.BigIntegerField()
    type_id = models.IntegerField(db_index=True)

    quantity = models.BigIntegerField(default=0)
    runs = models.IntegerField(default=0)

    is_included = models.BooleanField(default=False, db_index=True)
    is_blueprint_copy = models.BooleanField(default=False, db_index=True)
    is_singleton = models.BooleanField(default=False)
    material_efficiency = models.IntegerField(default=0)
    time_efficiency = models.IntegerField(default=0)

    last_synced = models.DateTimeField(auto_now=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        verbose_name = _("Public Jita Contract Item")
        verbose_name_plural = _("Public Jita Contract Items")
        default_permissions = ()
        unique_together = [["contract", "record_id"]]
        indexes = [
            models.Index(fields=["contract", "type_id"]),
            models.Index(
                fields=[
                    "type_id",
                    "is_included",
                    "is_blueprint_copy",
                ]
            ),
        ]

    def __str__(self):
        return (
            f"Public contract {self.contract_id} item {self.type_id} x{self.quantity}"
        )


class SdeIndustryActivityMaterial(models.Model):
    """Industry materials for SDE blueprints (manufacturing/reactions)."""

    eve_type = models.ForeignKey(
        ItemType,
        on_delete=models.CASCADE,
        related_name="industry_materials",
        db_column="eve_type_id",
    )
    activity_id = models.IntegerField(db_index=True)
    material_eve_type = models.ForeignKey(
        ItemType,
        on_delete=models.CASCADE,
        related_name="+",
        db_column="material_eve_type_id",
    )
    quantity = models.PositiveIntegerField(default=0)

    class Meta:
        default_permissions = ()
        indexes = [
            models.Index(fields=["eve_type", "activity_id"]),
            models.Index(fields=["material_eve_type", "activity_id"]),
        ]
        constraints = [
            models.UniqueConstraint(
                fields=["eve_type", "material_eve_type", "activity_id"],
                name="indy_hub_sdeactivitymaterial_unique",
            )
        ]

    def __str__(self):
        return (
            f"{self.eve_type_id}:{self.activity_id} -> "
            f"{self.material_eve_type_id} x{self.quantity}"
        )


class SdeIndustryActivityProduct(models.Model):
    """Industry products for SDE blueprints (manufacturing/reactions)."""

    eve_type = models.ForeignKey(
        ItemType,
        on_delete=models.CASCADE,
        related_name="industry_products",
        db_column="eve_type_id",
    )
    activity_id = models.IntegerField(db_index=True)
    product_eve_type = models.ForeignKey(
        ItemType,
        on_delete=models.CASCADE,
        related_name="+",
        db_column="product_eve_type_id",
    )
    quantity = models.PositiveIntegerField(default=0)

    class Meta:
        default_permissions = ()
        indexes = [
            models.Index(fields=["eve_type", "activity_id"]),
            models.Index(fields=["product_eve_type", "activity_id"]),
        ]
        constraints = [
            models.UniqueConstraint(
                fields=["eve_type", "product_eve_type", "activity_id"],
                name="indy_hub_sdeactivityproduct_unique",
            )
        ]

    def __str__(self):
        return (
            f"{self.eve_type_id}:{self.activity_id} -> "
            f"{self.product_eve_type_id} x{self.quantity}"
        )


class SdeMarketGroup(models.Model):
    """Market group hierarchy imported from the SDE."""

    id = models.BigIntegerField(primary_key=True)
    name = models.CharField(max_length=255)
    parent = models.ForeignKey(
        "self",
        on_delete=models.SET_NULL,
        related_name="children",
        null=True,
        blank=True,
        db_column="parent_market_group_id",
    )

    class Meta:
        default_permissions = ()
        indexes = [
            models.Index(fields=["parent"]),
        ]

    def __str__(self):
        return f"{self.name} ({self.id})"


class CompressedOreCache(models.Model):
    """Cache for compressed ore reprocessing data and prices."""

    # Cache version - increment when filtering logic changes to force rebuild
    CACHE_VERSION = (
        5  # Incremented to force rebuild after excluding batch compressed ore variants
    )

    ore_type_id = models.IntegerField(primary_key=True)
    ore_name = models.CharField(max_length=255)

    # Reprocessing outputs (JSON field storing {mineral_type_id: quantity})
    reprocessing_outputs = models.JSONField(default=dict)

    # Pricing data
    buy_price = models.DecimalField(
        max_digits=20, decimal_places=2, null=True, blank=True
    )
    sell_price = models.DecimalField(
        max_digits=20, decimal_places=2, null=True, blank=True
    )

    # Cache metadata
    reprocessing_data_updated = models.DateTimeField(auto_now_add=True)
    pricing_data_updated = models.DateTimeField(null=True, blank=True)
    cache_version = models.IntegerField(default=1)

    class Meta:
        default_permissions = ()
        indexes = [
            models.Index(fields=["pricing_data_updated"]),
        ]

    def __str__(self):
        return f"{self.ore_name} ({self.ore_type_id})"

    @property
    def is_pricing_stale(self):
        """Check if pricing data is older than 7 days."""
        if not self.pricing_data_updated:
            return True
        return timezone.now() - self.pricing_data_updated > timedelta(days=7)

    @classmethod
    def needs_initial_setup(cls):
        """Check if we need to populate the cache for the first time or if version is outdated."""
        if cls.objects.count() == 0:
            return True

        # Check if any entries have old cache version
        old_version_exists = cls.objects.filter(
            models.Q(cache_version__lt=cls.CACHE_VERSION)
            | models.Q(cache_version__isnull=True)
        ).exists()

        return old_version_exists

    @classmethod
    def needs_price_update(cls):
        """Check if any prices are stale or missing."""
        stale_cutoff = timezone.now() - timedelta(days=7)
        return cls.objects.filter(
            models.Q(pricing_data_updated__isnull=True)
            | models.Q(pricing_data_updated__lt=stale_cutoff)
        ).exists()
