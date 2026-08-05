import type { NotFoundRouteProps } from "@tanstack/react-router";

/**
 * NotFound component for 404 errors.
 */
export function NotFound({}: NotFoundRouteProps) {
  return (
    <div className="space-y-3">
      <h2 className="text-2xl font-semibold text-foreground">Page Not Found</h2>
      <p className="leading-relaxed text-muted-foreground">
        The page you're looking for doesn't exist or has been moved.
      </p>
    </div>
  );
}
